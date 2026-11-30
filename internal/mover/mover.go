package mover

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/dustin/go-humanize"
	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/events"
	"github.com/PBXg33k/g33k-storage/internal/planner"
	"github.com/PBXg33k/g33k-storage/internal/store"
	"golang.org/x/sys/unix"
	"lukechampine.com/blake3"
)

type devIno struct {
	dev uint64
	ino uint64
}

type Summary struct {
	Attempted    int
	Succeeded    int
	SkippedOpen  int
	SkippedOther int
	Failed       int
	BytesMoved   uint64
	Drained      bool // stopped between moves because a drain was requested
}

type Options struct {
	DryRun bool
	// Drain, once closed, finishes the move in progress and starts no more. Unlike cancelling ctx it
	// is not an error.
	Drain <-chan struct{}
	// Events records every move. May be nil; dry runs record nothing.
	Events *events.Emitter
}

var tmpSeq uint64

func Execute(ctx context.Context, cfg *config.Config, st *store.Store, plan *planner.Plan, dryRun bool) (*Summary, error) {
	return ExecuteWithOptions(ctx, cfg, st, plan, Options{DryRun: dryRun})
}

func ExecuteWithOptions(ctx context.Context, cfg *config.Config, st *store.Store, plan *planner.Plan, opts Options) (*Summary, error) {
	dryRun := opts.DryRun
	ev := opts.Events
	if dryRun {
		ev = nil
	}
	sum := &Summary{}
	if len(plan.Moves) == 0 {
		return sum, nil
	}
	draining := func() bool {
		select {
		case <-opts.Drain:
			return true
		default:
			return false
		}
	}
	if draining() {
		sum.Drained = true
		return sum, nil
	}

	if !dryRun {
		lockFile, err := acquireLock(cfg.LockPath)
		if err != nil {
			return nil, err
		}
		defer func() {
			_ = unix.Flock(int(lockFile.Fd()), unix.LOCK_UN)
			_ = lockFile.Close()
		}()
	}

	tiersByID := make(map[string]config.TierConfig, len(cfg.Tiers))
	for _, t := range cfg.Tiers {
		tiersByID[t.ID] = t
	}

	filteredOutTier := make(map[string]bool, len(plan.Tiers))
	targetExcludedTier := make(map[string]bool, len(plan.Tiers))
	for _, s := range plan.Tiers {
		if s.FilteredOut {
			filteredOutTier[s.Tier.ID] = true
			targetExcludedTier[s.Tier.ID] = true
		} else if s.TargetExcluded {
			targetExcludedTier[s.Tier.ID] = true
		}
	}

	if !dryRun {
		sweepStaleTempFiles(cfg, targetExcludedTier)
	}

	openSet := scanOpenInodes()

	var pausedBees []string
	if !dryRun && cfg.Mover.PauseBeesDuringMove {
		pausedBees = pauseActiveBees(cfg, filteredOutTier)
		defer resumeBees(pausedBees)
	}

	buf := make([]byte, 4*1024*1024) // 4 MiB streaming buffer
	for _, op := range plan.Moves {
		select {
		case <-ctx.Done():
			return sum, ctx.Err()
		default:
		}
		if draining() {
			sum.Drained = true
			return sum, nil
		}

		sum.Attempted++
		srcTier, okSrc := tiersByID[op.SrcTierID]
		dstTier, okDst := tiersByID[op.DstTierID]
		info := moveInfo(op, tiersByID)
		if !okSrc || !okDst || dstTier.ReadOnly || filteredOutTier[op.SrcTierID] || targetExcludedTier[op.DstTierID] {
			sum.SkippedOther++
			ev.Emit(&events.MoveSkipped{MoveInfo: info, Skip: events.SkipTierUnavailable})
			continue
		}

		if openSet[devIno{dev: op.Group.Dev, ino: op.Group.Ino}] {
			log.Printf("[mover] SKIP open file (%s -> %s): %s", op.SrcTierID, op.DstTierID, op.Group.RelPaths[0])
			sum.SkippedOpen++
			ev.Emit(&events.MoveSkipped{MoveInfo: info, Skip: events.SkipOpen})
			continue
		}

		if dryRun {
			log.Printf("[mover] DRY-RUN %s (%s -> %s, %s): %s [%s]",
				op.Kind, op.SrcTierID, op.DstTierID,
				humanize.IBytes(uint64(op.Group.Size)),
				strings.Join(op.Group.RelPaths, " + "), op.Reason)
			sum.Succeeded++
			sum.BytesMoved += uint64(op.Group.Size)
			continue
		}

		started := time.Now()
		digestHex, err := moveInodeGroup(ctx, cfg, srcTier, dstTier, op, buf)
		if err != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			log.Printf("[mover] stopped while copying %s (%s -> %s), source left in place", op.Group.RelPaths[0], op.SrcTierID, op.DstTierID)
			sum.SkippedOther++
			ev.Emit(&events.MoveSkipped{MoveInfo: info, Skip: events.SkipStopped})
			return sum, ctx.Err()
		}
		if err != nil {
			log.Printf("[mover] ERROR moving %s (%s -> %s): %v", op.Group.RelPaths[0], op.SrcTierID, op.DstTierID, err)
			sum.Failed++
			ev.Emit(&events.MoveFailed{MoveInfo: info, DurationMS: time.Since(started).Milliseconds(), Error: err.Error()})
			continue
		}

		sum.Succeeded++
		sum.BytesMoved += uint64(op.Group.Size)
		ev.Emit(&events.Move{MoveInfo: info, DurationMS: time.Since(started).Milliseconds()})

		if st != nil {
			for _, rp := range op.Group.RelPaths {
				if !op.RescueReadOnly {
					if err := st.DeleteHash(op.SrcTierID, rp); err != nil {
						log.Printf("[mover] state DB: delete hash %s: %v", rp, err)
					}
				}
				if digestHex != "" {
					mtimeNs := op.Group.MtimeSec*1e9 + op.Group.MtimeNsec
					if err := st.UpsertHash(store.HashRecord{
						TierID:  op.DstTierID,
						RelPath: rp,
						Size:    op.Group.Size,
						MtimeNs: mtimeNs,
						Blake3:  digestHex,
					}); err != nil {
						log.Printf("[mover] state DB: record hash %s: %v", rp, err)
					}
				}
				if err := st.RecordMove(string(op.Kind), rp, op.SrcTierID, op.DstTierID, op.Group.Size, digestHex); err != nil {
					log.Printf("[mover] state DB: record move %s: %v", rp, err)
				}
			}
		}

		log.Printf("[mover] OK %s %s -> %s (%s): %s",
			op.Kind, op.SrcTierID, op.DstTierID,
			humanize.IBytes(uint64(op.Group.Size)),
			strings.Join(op.Group.RelPaths, " + "))
	}

	return sum, nil
}

func moveInfo(op planner.MoveOp, tiers map[string]config.TierConfig) events.MoveInfo {
	rank := func(id string) int {
		if t, ok := tiers[id]; ok {
			return t.Rank
		}
		return -1
	}
	paths := make([]events.Path, len(op.Group.RelPaths))
	for i, p := range op.Group.RelPaths {
		paths[i] = events.Path(p)
	}
	return events.MoveInfo{
		Kind: string(op.Kind), Reason: op.Reason, Rule: op.Group.MatchedRule,
		Src: op.SrcTierID, SrcRank: rank(op.SrcTierID), Dst: op.DstTierID, DstRank: rank(op.DstTierID),
		Size: op.Group.Size, Paths: paths, Rescue: op.RescueReadOnly,
	}
}

func moveInodeGroup(
	ctx context.Context,
	cfg *config.Config,
	srcTier, dstTier config.TierConfig,
	op planner.MoveOp,
	buf []byte,
) (string, error) {
	primaryRel := filepath.FromSlash(op.Group.RelPaths[0])
	if srcTier.RequiresMountPoint() {
		if err := btrfs.VerifyMountPoint(srcTier.MountPoint); err != nil {
			return "", fmt.Errorf("source tier %s unmounted: %w", srcTier.ID, err)
		}
	}
	if dstTier.RequiresMountPoint() {
		if err := btrfs.VerifyMountPoint(dstTier.MountPoint); err != nil {
			return "", fmt.Errorf("destination tier %s unmounted: %w", dstTier.ID, err)
		}
	}
	srcPrimary := filepath.Join(srcTier.StorageRoot, primaryRel)
	dstPrimary := filepath.Join(dstTier.StorageRoot, primaryRel)

	// Guard: never overwrite an unexpected existing file on destination
	if _, err := os.Lstat(dstPrimary); err == nil {
		return "", fmt.Errorf("destination already exists: %s", dstPrimary)
	}

	srcInfoBefore, err := os.Lstat(srcPrimary)
	if err != nil {
		return "", fmt.Errorf("stat source: %w", err)
	}
	if !srcInfoBefore.Mode().IsRegular() {
		return "", fmt.Errorf("source not regular file: %s", srcPrimary)
	}

	if err := ensureParentDirs(srcTier.StorageRoot, dstTier.StorageRoot, primaryRel); err != nil {
		return "", fmt.Errorf("mkdir parents: %w", err)
	}

	seq := atomic.AddUint64(&tmpSeq, 1)
	tmpName := fmt.Sprintf(".g33k-tmp-%d-%d", os.Getpid(), seq)
	tmpPath := filepath.Join(filepath.Dir(dstPrimary), tmpName)

	srcFile, err := os.Open(srcPrimary)
	if err != nil {
		return "", fmt.Errorf("open source: %w", err)
	}
	defer srcFile.Close()

	dstFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, os.FileMode(op.Group.Mode))
	if err != nil {
		return "", fmt.Errorf("create temp %s: %w", tmpPath, err)
	}

	cleanupTmp := true
	defer func() {
		_ = dstFile.Close()
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	hasher := blake3.New(32, nil)
	var written int64
	const fadviseWindow = 32 * 1024 * 1024
	var lastAdvise int64
	isRemoteJuiceFS := dstTier.FSType == "juicefs"

	for {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		default:
		}
		nr, rerr := srcFile.Read(buf)
		if nr > 0 {
			if cfg.Mover.VerifyBlake3 {
				_, _ = hasher.Write(buf[:nr])
			}
			nw, werr := dstFile.Write(buf[:nr])
			if werr != nil {
				return "", fmt.Errorf("write temp: %w", werr)
			}
			if nw != nr {
				return "", io.ErrShortWrite
			}
			written += int64(nw)
			if written-lastAdvise >= fadviseWindow {
				_ = unix.Fadvise(int(srcFile.Fd()), lastAdvise, written-lastAdvise, unix.FADV_DONTNEED)
				if !isRemoteJuiceFS {
					_ = unix.Fadvise(int(dstFile.Fd()), lastAdvise, written-lastAdvise, unix.FADV_DONTNEED)
				}
				lastAdvise = written
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return "", fmt.Errorf("read source: %w", rerr)
		}
	}

	// Verify source did not change while copying
	srcInfoAfter, err := srcFile.Stat()
	if err != nil {
		return "", fmt.Errorf("restat source: %w", err)
	}
	stAfter, ok := srcInfoAfter.Sys().(*syscall.Stat_t)
	if !ok || srcInfoAfter.Size() != written || stAfter.Mtim.Sec != op.Group.MtimeSec || stAfter.Mtim.Nsec != op.Group.MtimeNsec {
		return "", fmt.Errorf("source modified during copy (%s)", srcPrimary)
	}

	digestHex := ""
	if cfg.Mover.VerifyBlake3 {
		srcSum := hasher.Sum(nil)
		digestHex = hex.EncodeToString(srcSum)
	}

	// Best-effort ownership preservation (succeeds as root)
	_ = dstFile.Chown(int(op.Group.Uid), int(op.Group.Gid))
	_ = dstFile.Chmod(os.FileMode(op.Group.Mode))

	if err := dstFile.Sync(); err != nil {
		return "", fmt.Errorf("fsync temp: %w", err)
	}
	_ = unix.Fadvise(int(srcFile.Fd()), 0, 0, unix.FADV_DONTNEED)
	if !isRemoteJuiceFS {
		_ = unix.Fadvise(int(dstFile.Fd()), 0, 0, unix.FADV_DONTNEED)
	}
	if err := dstFile.Close(); err != nil {
		return "", fmt.Errorf("close temp: %w", err)
	}

	// Destination verification before atomic rename:
	// - Local/LAN block tiers: drop page cache and read back full BLAKE3 digest from disk.
	// - JuiceFS S3 tiers: Sync()+Close() synchronously commits authenticated S3 blocks + metadata;
	//   avoid re-downloading the entire file over WAN unless verify_blake3_remote is enabled.
	if cfg.Mover.VerifyBlake3 && (!isRemoteJuiceFS || cfg.Mover.VerifyBlake3Remote) {
		dstDigest, err := hashFile(tmpPath, buf)
		if err != nil {
			return "", fmt.Errorf("verify destination hash: %w", err)
		}
		if dstDigest != digestHex {
			return "", fmt.Errorf("BLAKE3 mismatch after copy: src=%s dst=%s", digestHex, dstDigest)
		}
	} else if isRemoteJuiceFS {
		dstInfo, err := os.Lstat(tmpPath)
		if err != nil {
			return "", fmt.Errorf("stat committed temp %s: %w", tmpPath, err)
		}
		if dstInfo.Size() != written {
			return "", fmt.Errorf("destination size mismatch after close: wrote=%d got=%d", written, dstInfo.Size())
		}
	}

	// Restore exact timestamps on temp file prior to atomic rename
	ts := []unix.Timespec{
		{Sec: op.Group.AtimeSec, Nsec: op.Group.AtimeNsec},
		{Sec: op.Group.MtimeSec, Nsec: op.Group.MtimeNsec},
	}
	_ = unix.UtimesNanoAt(unix.AT_FDCWD, tmpPath, ts, unix.AT_SYMLINK_NOFOLLOW)

	if err := os.Rename(tmpPath, dstPrimary); err != nil {
		return "", fmt.Errorf("atomic rename %s -> %s: %w", tmpPath, dstPrimary, err)
	}
	cleanupTmp = false
	fsyncDir(filepath.Dir(dstPrimary))

	// Recreate any hardlink siblings on destination tier before removing sources
	var createdSiblings []string
	for _, sibSlash := range op.Group.RelPaths[1:] {
		sibRel := filepath.FromSlash(sibSlash)
		dstSib := filepath.Join(dstTier.StorageRoot, sibRel)
		if err := ensureParentDirs(srcTier.StorageRoot, dstTier.StorageRoot, sibRel); err != nil {
			rollbackDestinations(dstPrimary, createdSiblings)
			return "", fmt.Errorf("mkdir sibling parent: %w", err)
		}
		if err := os.Link(dstPrimary, dstSib); err != nil {
			rollbackDestinations(dstPrimary, createdSiblings)
			return "", fmt.Errorf("hardlink sibling %s -> %s: %w", dstPrimary, dstSib, err)
		}
		createdSiblings = append(createdSiblings, dstSib)
		fsyncDir(filepath.Dir(dstSib))
	}

	if op.RescueReadOnly {
		log.Printf("[mover] RESCUED hot file from read-only tier %s -> %s (shadowed source kept on RO tier until repaired): %s",
			op.SrcTierID, op.DstTierID, primaryRel)
		return digestHex, nil
	}

	// Remove source paths only after every destination link is safely synced
	for _, rpSlash := range op.Group.RelPaths {
		srcP := filepath.Join(srcTier.StorageRoot, filepath.FromSlash(rpSlash))
		if err := os.Remove(srcP); err != nil && !os.IsNotExist(err) {
			log.Printf("[mover] warning: remove source %s after verified copy: %v", srcP, err)
		} else {
			pruneEmptyParents(srcTier.StorageRoot, filepath.Dir(srcP))
		}
	}

	return digestHex, nil
}

func hashFile(path string, buf []byte) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := blake3.New(32, nil)
	if _, err := io.CopyBuffer(h, f, buf); err != nil {
		return "", err
	}
	_ = unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED)
	return hex.EncodeToString(h.Sum(nil)), nil
}

func rollbackDestinations(primary string, siblings []string) {
	for _, s := range siblings {
		_ = os.Remove(s)
	}
	_ = os.Remove(primary)
}

func ensureParentDirs(srcRoot, dstRoot, relPath string) error {
	dirRel := filepath.Dir(relPath)
	if dirRel == "." || dirRel == "" {
		return os.MkdirAll(dstRoot, 0o755)
	}
	parts := strings.Split(dirRel, string(filepath.Separator))
	curSrc := srcRoot
	curDst := dstRoot
	if err := os.MkdirAll(curDst, 0o755); err != nil {
		return err
	}
	for _, p := range parts {
		if p == "" || p == "." {
			continue
		}
		curSrc = filepath.Join(curSrc, p)
		curDst = filepath.Join(curDst, p)
		if _, err := os.Stat(curDst); err == nil {
			continue
		}
		mode := os.FileMode(0o755)
		uid, gid := -1, -1
		if stInfo, err := os.Stat(curSrc); err == nil {
			mode = stInfo.Mode().Perm()
			if st, ok := stInfo.Sys().(*syscall.Stat_t); ok {
				uid = int(st.Uid)
				gid = int(st.Gid)
			}
		}
		if err := os.Mkdir(curDst, mode); err != nil && !os.IsExist(err) {
			return err
		}
		if uid >= 0 && gid >= 0 {
			_ = os.Chown(curDst, uid, gid)
		}
	}
	return nil
}

func pruneEmptyParents(stopRoot, dir string) {
	stopClean := filepath.Clean(stopRoot)
	cur := filepath.Clean(dir)
	for cur != stopClean && strings.HasPrefix(cur, stopClean+string(filepath.Separator)) {
		if err := os.Remove(cur); err != nil {
			return
		}
		cur = filepath.Dir(cur)
	}
}

func fsyncDir(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync()
	_ = d.Close()
}

func acquireLock(lockPath string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o755); err != nil {
		return nil, fmt.Errorf("mkdir lock dir: %w", err)
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open lock %s: %w", lockPath, err)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("another g33k-storage mover/bees task holds %s: %w", lockPath, err)
	}
	_ = f.Truncate(0)
	_, _ = fmt.Fprintf(f, "%d\n", os.Getpid())
	return f, nil
}

func sweepStaleTempFiles(cfg *config.Config, skipTiers map[string]bool) {
	cutoff := time.Now().Add(-30 * time.Minute)
	for _, t := range cfg.Tiers {
		if t.ReadOnly || skipTiers[t.ID] {
			continue
		}
		if t.RequiresMountPoint() {
			if err := btrfs.VerifyMountPoint(t.MountPoint); err != nil {
				continue
			}
		}
		_ = filepath.WalkDir(t.StorageRoot, func(path string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			if strings.HasPrefix(d.Name(), ".g33k-tmp-") {
				if info, ierr := d.Info(); ierr == nil && info.ModTime().Before(cutoff) {
					log.Printf("[mover] sweeping stale temp file %s", path)
					_ = os.Remove(path)
				}
			}
			return nil
		})
	}
}

// scanOpenInodes walks /proc/[0-9]*/fd once to identify all currently open regular-file (dev, ino) pairs.
func scanOpenInodes() map[devIno]bool {
	open := make(map[devIno]bool, 512)
	selfPID := strconv.Itoa(os.Getpid())
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return open
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		pid := e.Name()
		if pid == selfPID || pid[0] < '0' || pid[0] > '9' {
			continue
		}
		fdDir := "/proc/" + pid + "/fd"
		fds, err := os.ReadDir(fdDir)
		if err != nil {
			continue
		}
		for _, fd := range fds {
			var st syscall.Stat_t
			if err := syscall.Stat(fdDir+"/"+fd.Name(), &st); err == nil {
				if (st.Mode & syscall.S_IFMT) == syscall.S_IFREG {
					open[devIno{dev: st.Dev, ino: st.Ino}] = true
				}
			}
		}
	}
	return open
}

func pauseActiveBees(cfg *config.Config, skipTiers map[string]bool) []string {
	var paused []string
	for _, t := range cfg.Tiers {
		if t.BeesUnit == "" || skipTiers[t.ID] {
			continue
		}
		if exec.Command("systemctl", "is-active", "--quiet", t.BeesUnit).Run() == nil {
			log.Printf("[mover] pausing %s while moving extents", t.BeesUnit)
			if err := exec.Command("systemctl", "stop", t.BeesUnit).Run(); err == nil {
				paused = append(paused, t.BeesUnit)
			}
		}
	}
	return paused
}

func resumeBees(units []string) {
	for _, u := range units {
		log.Printf("[mover] resuming %s", u)
		_ = exec.Command("systemctl", "start", u).Run()
	}
}
