package critical

import (
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
)

type Summary struct {
	TargetTiers int
	FilesSynced int
	FilesPruned int
	BytesSynced uint64
}

// Sync mirrors configured critical host/NVMe config paths into `<tier.MountPoint>/<replica_dir_name>/`
// (locked down with 0700 permissions) across every healthy non-JuiceFS RW tier.
func Sync(cfg *config.Config, dryRun bool) (*Summary, error) {
	sum := &Summary{}
	if !cfg.CriticalSync.Enabled || len(cfg.CriticalSync.Sources) == 0 {
		return sum, nil
	}

	replicaDirName := cfg.CriticalSync.ReplicaDirName
	if replicaDirName == "" {
		replicaDirName = ".critical-replica"
	}

	var targets []config.TierConfig
	for _, t := range cfg.Tiers {
		// Replicas go to local pools only: a network tier can hang the sync.
		if t.ReadOnly || t.FSType == "juicefs" || t.IsNetwork() {
			continue
		}
		u, err := btrfs.InspectTierMount(t.MountPoint, t.FSType, t.RequiresMountPoint())
		if err != nil || u.KernelReadOnly {
			log.Printf("[critical-sync] skipping unavailable/RO tier %s (%s)", t.ID, t.MountPoint)
			continue
		}
		targets = append(targets, t)
	}
	sum.TargetTiers = len(targets)

	buf := make([]byte, 1024*1024)
	for _, srcRaw := range cfg.CriticalSync.Sources {
		srcClean := filepath.Clean(srcRaw)
		srcInfo, err := os.Lstat(srcClean)
		if err != nil {
			log.Printf("[critical-sync] note: skipping missing source %s", srcClean)
			continue
		}

		relSlot := strings.TrimPrefix(filepath.ToSlash(srcClean), "/")
		for _, t := range targets {
			// Skip mirroring a path onto the exact same mountpoint it already resides on
			if strings.HasPrefix(srcClean, t.MountPoint+string(filepath.Separator)) {
				continue
			}

			replicaRoot := filepath.Join(t.MountPoint, replicaDirName)
			if !dryRun {
				if err := os.MkdirAll(replicaRoot, 0o700); err != nil {
					return sum, fmt.Errorf("mkdir %s: %w", replicaRoot, err)
				}
				_ = os.Chmod(replicaRoot, 0o700)
			}

			dstSlot := filepath.Join(replicaRoot, filepath.FromSlash(relSlot))
			if srcInfo.Mode().IsRegular() {
				synced, bytesCopied, err := syncOneFile(srcClean, dstSlot, srcInfo, buf, dryRun)
				if err != nil {
					log.Printf("[critical-sync] error syncing %s -> %s: %v", srcClean, dstSlot, err)
					continue
				}
				if synced {
					sum.FilesSynced++
					sum.BytesSynced += bytesCopied
				}
			} else if srcInfo.IsDir() {
				fCount, pCount, bCount, err := syncDirTree(srcClean, dstSlot, buf, dryRun)
				if err != nil {
					log.Printf("[critical-sync] error syncing dir %s -> %s: %v", srcClean, dstSlot, err)
					continue
				}
				sum.FilesSynced += fCount
				sum.FilesPruned += pCount
				sum.BytesSynced += bCount
			}
		}
	}
	return sum, nil
}

func syncDirTree(srcDir, dstDir string, buf []byte, dryRun bool) (synced int, pruned int, bytesCopied uint64, err error) {
	validRel := make(map[string]bool)
	err = filepath.WalkDir(srcDir, func(path string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return nil
		}
		rel, rerr := filepath.Rel(srcDir, path)
		if rerr != nil || rel == "." {
			return nil
		}
		validRel[rel] = true
		dstPath := filepath.Join(dstDir, rel)
		if d.IsDir() {
			if !dryRun {
				_ = os.MkdirAll(dstPath, 0o700)
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return nil
		}
		did, n, ferr := syncOneFile(path, dstPath, info, buf, dryRun)
		if ferr != nil {
			return ferr
		}
		if did {
			synced++
			bytesCopied += n
		}
		return nil
	})
	if err != nil {
		return synced, pruned, bytesCopied, err
	}

	// Prune stale files removed from source directory
	if _, statErr := os.Stat(dstDir); statErr == nil {
		_ = filepath.WalkDir(dstDir, func(path string, d fs.DirEntry, werr error) error {
			if werr != nil || d.IsDir() {
				return nil
			}
			rel, rerr := filepath.Rel(dstDir, path)
			if rerr != nil || strings.HasPrefix(d.Name(), ".g33k-sync-") {
				return nil
			}
			if !validRel[rel] {
				pruned++
				if !dryRun {
					_ = os.Remove(path)
				}
			}
			return nil
		})
	}
	return synced, pruned, bytesCopied, nil
}

func syncOneFile(src, dst string, srcInfo os.FileInfo, buf []byte, dryRun bool) (bool, uint64, error) {
	if dstInfo, err := os.Stat(dst); err == nil {
		if dstInfo.Size() == srcInfo.Size() && dstInfo.ModTime().Equal(srcInfo.ModTime()) {
			return false, 0, nil // already up to date
		}
	}
	if dryRun {
		log.Printf("[critical-sync] DRY-RUN %s -> %s", src, dst)
		return true, uint64(srcInfo.Size()), nil
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return false, 0, err
	}

	in, err := os.Open(src)
	if err != nil {
		return false, 0, err
	}
	defer in.Close()

	tmp := filepath.Join(filepath.Dir(dst), fmt.Sprintf(".g33k-sync-%d-%s", os.Getpid(), filepath.Base(dst)))
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, srcInfo.Mode().Perm()&0o700|0o600)
	if err != nil {
		return false, 0, err
	}
	n, cerr := io.CopyBuffer(out, in, buf)
	if cerr != nil {
		_ = out.Close()
		_ = os.Remove(tmp)
		return false, 0, cerr
	}
	if st, ok := srcInfo.Sys().(*syscall.Stat_t); ok {
		_ = out.Chown(int(st.Uid), int(st.Gid))
	}
	_ = out.Chmod(srcInfo.Mode().Perm())
	if serr := out.Sync(); serr != nil {
		_ = out.Close()
		_ = os.Remove(tmp)
		return false, 0, serr
	}
	_ = out.Close()
	_ = os.Chtimes(tmp, srcInfo.ModTime(), srcInfo.ModTime())
	if rerr := os.Rename(tmp, dst); rerr != nil {
		_ = os.Remove(tmp)
		return false, 0, rerr
	}
	return true, uint64(n), nil
}
