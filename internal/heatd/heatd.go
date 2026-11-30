package heatd

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/store"
	"golang.org/x/sys/unix"
)

type pidVerdict struct {
	ignore  bool
	expires time.Time
}

// maxPending bounds events kept while the DB is unavailable.
const maxPending = 50_000

type Daemon struct {
	cfg   *config.Config
	store *store.Store
	self  int32

	ignoreComms map[string]bool
	pidMu       sync.Mutex
	pidCache    map[int32]pidVerdict

	batchMu sync.Mutex
	pending map[string]*store.ReadEvent
}

func New(cfg *config.Config, st *store.Store) *Daemon {
	ic := make(map[string]bool, len(cfg.Heat.IgnoreComms))
	for _, c := range cfg.Heat.IgnoreComms {
		ic[strings.TrimSpace(c)] = true
	}
	return &Daemon{
		cfg:         cfg,
		store:       st,
		self:        int32(os.Getpid()),
		ignoreComms: ic,
		pidCache:    make(map[int32]pidVerdict, 256),
		pending:     make(map[string]*store.ReadEvent, 512),
	}
}

func (d *Daemon) Run(ctx context.Context) error {
	if err := CheckDatabaseNotWatched(d.cfg); err != nil {
		return err
	}
	fanFd, err := unix.FanotifyInit(
		unix.FAN_CLASS_NOTIF|unix.FAN_CLOEXEC|unix.FAN_NONBLOCK,
		unix.O_RDONLY|unix.O_LARGEFILE,
	)
	if err != nil {
		return fmt.Errorf("fanotify_init (requires root / CAP_SYS_ADMIN): %w", err)
	}
	defer unix.Close(fanFd)

	d.refreshMarks(fanFd, true)

	flushTicker := time.NewTicker(time.Duration(d.cfg.Heat.FlushIntervalSec) * time.Second)
	defer flushTicker.Stop()

	markTicker := time.NewTicker(60 * time.Second)
	defer markTicker.Stop()

	buf := make([]byte, 64*1024)
	pollFds := []unix.PollFd{{Fd: int32(fanFd), Events: unix.POLLIN}}

	for {
		select {
		case <-ctx.Done():
			d.flush()
			return nil
		case <-flushTicker.C:
			d.flush()
			d.prunePIDCache()
		case <-markTicker.C:
			d.refreshMarks(fanFd, false)
		default:
		}

		n, err := unix.Poll(pollFds, 500)
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			return fmt.Errorf("poll fanotify: %w", err)
		}
		if n == 0 || (pollFds[0].Revents&unix.POLLIN) == 0 {
			continue
		}

		bytesRead, err := unix.Read(fanFd, buf)
		if err != nil {
			if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EINTR) {
				continue
			}
			return fmt.Errorf("read fanotify: %w", err)
		}
		d.processBuffer(buf[:bytesRead])
	}
}

func (d *Daemon) refreshMarks(fanFd int, logSuccess bool) {
	seen := make(map[string]bool)
	for _, t := range d.cfg.Tiers {
		if seen[t.MountPoint] {
			continue
		}
		seen[t.MountPoint] = true
		if t.RequiresMountPoint() {
			if err := btrfs.VerifyMountPoint(t.MountPoint); err != nil {
				if logSuccess {
					log.Printf("[heatd] skipping unmounted tier %s (%s): %v", t.MountPoint, t.ID, err)
				}
				continue
			}
		}
		if _, err := os.Stat(t.MountPoint); err != nil {
			if logSuccess {
				log.Printf("[heatd] skipping missing mount %s (%s): %v", t.MountPoint, t.ID, err)
			}
			continue
		}
		// Tiers can be mounted (or the DB mount lost) after startup, so recheck before every mark.
		if err := checkTier(d.cfg.DatabasePath, t.MountPoint); err != nil {
			log.Printf("[heatd] NOT watching %s (tier=%s): %v", t.MountPoint, t.ID, err)
			continue
		}
		err := unix.FanotifyMark(
			fanFd,
			unix.FAN_MARK_ADD|unix.FAN_MARK_MOUNT,
			unix.FAN_CLOSE_NOWRITE,
			unix.AT_FDCWD,
			t.MountPoint,
		)
		if err != nil {
			if logSuccess {
				log.Printf("[heatd] warning: fanotify_mark %s (%s): %v", t.MountPoint, t.ID, err)
			}
		} else if logSuccess {
			log.Printf("[heatd] watching %s (tier=%s)", t.MountPoint, t.ID)
		}
	}
}

func (d *Daemon) processBuffer(data []byte) {
	const metaSize = 24
	offset := 0
	for offset+metaSize <= len(data) {
		evLen := int(binary.NativeEndian.Uint32(data[offset : offset+4]))
		vers := data[offset+4]
		metaLen := int(binary.NativeEndian.Uint16(data[offset+6 : offset+8]))
		mask := binary.NativeEndian.Uint64(data[offset+8 : offset+16])
		fd := int32(binary.NativeEndian.Uint32(data[offset+16 : offset+20]))
		pid := int32(binary.NativeEndian.Uint32(data[offset+20 : offset+24]))

		if evLen < metaSize || offset+evLen > len(data) {
			break
		}
		if vers != unix.FANOTIFY_METADATA_VERSION || metaLen < metaSize {
			if fd >= 0 {
				_ = unix.Close(int(fd))
			}
			offset += evLen
			continue
		}

		if fd >= 0 {
			if (mask & unix.FAN_CLOSE_NOWRITE) != 0 {
				d.handleEvent(int(fd), pid)
			}
			_ = unix.Close(int(fd))
		}
		offset += evLen
	}
}

func (d *Daemon) handleEvent(fd int, pid int32) {
	if pid == d.self || d.shouldIgnorePID(pid) {
		return
	}
	target, err := os.Readlink("/proc/self/fd/" + strconv.Itoa(fd))
	if err != nil || strings.HasSuffix(target, " (deleted)") {
		return
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return
	}
	if (st.Mode & unix.S_IFMT) != unix.S_IFREG {
		return
	}
	// Ignore tiny tiny probes or empty files if empty
	if st.Size <= 0 {
		return
	}

	tierID, relPath, ok := d.matchStoragePath(target)
	if !ok || strings.HasPrefix(filepath.Base(relPath), ".g33k-tmp-") {
		return
	}
	relDir := filepath.ToSlash(filepath.Dir(relPath))

	d.batchMu.Lock()
	if cur, exists := d.pending[relPath]; exists {
		cur.Count++
		cur.TierID = tierID
	} else {
		d.pending[relPath] = &store.ReadEvent{
			TierID:  tierID,
			RelPath: relPath,
			RelDir:  relDir,
			Count:   1,
		}
	}
	d.batchMu.Unlock()
}

func (d *Daemon) matchStoragePath(absPath string) (tierID string, relPath string, ok bool) {
	clean := filepath.Clean(absPath)
	for _, t := range d.cfg.Tiers {
		prefix := t.StorageRoot + string(filepath.Separator)
		if strings.HasPrefix(clean, prefix) {
			rel := filepath.ToSlash(strings.TrimPrefix(clean, prefix))
			if rel != "" && rel != "." {
				return t.ID, rel, true
			}
		}
	}
	return "", "", false
}

func (d *Daemon) shouldIgnorePID(pid int32) bool {
	if pid <= 0 {
		return false
	}
	now := time.Now()

	d.pidMu.Lock()
	if v, ok := d.pidCache[pid]; ok && now.Before(v.expires) {
		d.pidMu.Unlock()
		return v.ignore
	}
	d.pidMu.Unlock()

	ignore := false
	pidStr := strconv.Itoa(int(pid))
	if commBytes, err := os.ReadFile("/proc/" + pidStr + "/comm"); err == nil {
		comm := strings.TrimSpace(string(commBytes))
		if d.ignoreComms[comm] {
			ignore = true
		}
	}
	if !ignore && len(d.cfg.Heat.IgnoreCgroupSubstrings) > 0 {
		if cgBytes, err := os.ReadFile("/proc/" + pidStr + "/cgroup"); err == nil {
			cg := string(cgBytes)
			for _, sub := range d.cfg.Heat.IgnoreCgroupSubstrings {
				if sub != "" && strings.Contains(cg, sub) {
					ignore = true
					break
				}
			}
		}
	}

	d.pidMu.Lock()
	d.pidCache[pid] = pidVerdict{ignore: ignore, expires: now.Add(15 * time.Second)}
	d.pidMu.Unlock()
	return ignore
}

func (d *Daemon) prunePIDCache() {
	now := time.Now()
	d.pidMu.Lock()
	for pid, v := range d.pidCache {
		if now.After(v.expires) {
			delete(d.pidCache, pid)
		}
	}
	d.pidMu.Unlock()
}

func (d *Daemon) flush() {
	d.batchMu.Lock()
	if len(d.pending) == 0 {
		d.batchMu.Unlock()
		return
	}
	events := make([]store.ReadEvent, 0, len(d.pending))
	for _, ev := range d.pending {
		events = append(events, *ev)
	}
	d.pending = make(map[string]*store.ReadEvent, 256)
	d.batchMu.Unlock()

	if err := d.store.RecordReadBatch(events, time.Now().Unix(), d.cfg.Heat.HalfLifeHours); err != nil {
		kept := d.requeue(events)
		log.Printf("[heatd] error flushing %d read events (%d requeued): %v", len(events), kept, err)
	}
}

// requeue merges events from a failed flush back into pending, dropping new paths beyond maxPending.
func (d *Daemon) requeue(events []store.ReadEvent) int {
	d.batchMu.Lock()
	defer d.batchMu.Unlock()
	kept := 0
	for _, ev := range events {
		if cur, ok := d.pending[ev.RelPath]; ok {
			cur.Count += ev.Count // keep the newer TierID
			kept++
			continue
		}
		if len(d.pending) >= maxPending {
			continue
		}
		e := ev
		d.pending[ev.RelPath] = &e
		kept++
	}
	return kept
}
