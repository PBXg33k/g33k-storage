package heatd

import (
	"fmt"
	"path/filepath"

	"golang.org/x/sys/unix"

	"github.com/PBXg33k/g33k-storage/internal/config"
)

func mountID(path string) (uint64, error) {
	var stx unix.Statx_t
	if err := unix.Statx(unix.AT_FDCWD, path, unix.AT_STATX_SYNC_AS_STAT, unix.STATX_MNT_ID, &stx); err != nil {
		return 0, fmt.Errorf("statx %s: %w", path, err)
	}
	if stx.Mask&unix.STATX_MNT_ID == 0 {
		return 0, fmt.Errorf("kernel does not report a mount id for %s (Linux >= 5.8 required)", path)
	}
	return stx.Mnt_id, nil
}

// CheckDatabaseNotWatched refuses a state DB on a mount heatd watches.
//
// fanotify hands heatd an fd for every file closed read-only on a watched mount, including state.db
// and its -wal/-shm. Closing that fd drops ALL of this process's POSIX locks on the file, silently
// removing SQLite's locks and letting another process replace the WAL underneath it, which corrupts
// the DB. Filtering events cannot help: the fd already exists and must be closed. FAN_MARK_MOUNT
// covers the whole mount, so path prefixes are irrelevant; mount ids are compared instead.
func CheckDatabaseNotWatched(cfg *config.Config) error {
	for _, t := range cfg.Tiers {
		if err := checkTier(cfg.DatabasePath, t.MountPoint); err != nil {
			return err
		}
	}
	return nil
}

func checkTier(dbPath, mountPoint string) error {
	tierID, err := mountID(mountPoint)
	if err != nil {
		return nil // missing tier: cannot be watched either
	}
	dbDir := filepath.Dir(dbPath)
	dbID, err := mountID(dbDir)
	if err != nil {
		return err
	}
	if dbID == tierID {
		return fmt.Errorf("database_path %s is on the same mount as watched tier %s: fanotify would drop SQLite's locks and corrupt the DB; move it to an unwatched mount (e.g. a dedicated tmpfs)", dbPath, mountPoint)
	}
	return nil
}
