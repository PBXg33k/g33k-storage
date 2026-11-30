package stats

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"time"
)

var backupFile = regexp.MustCompile(`^stats-\d{4}-\d{2}-(\d{2})\.db$`)

// Backup writes a checked copy named after the day to dir, which must exist, replacing an earlier one of
// the same day. It keeps the newest copies, and those of the first of each month.
func (d *DB) Backup(dir string, keep int, now time.Time) (string, error) {
	if keep < 1 {
		return "", errors.New("at least one backup must be kept")
	}
	final := filepath.Join(dir, "stats-"+d.day(now)+".db")
	tmp, err := os.CreateTemp(dir, ".stats-*.tmp") // mode 0600, and SQLite accepts an empty target
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if _, err := d.w.Exec("VACUUM INTO ?", tmp.Name()); err != nil {
		return "", err
	}
	if err := checkBackup(tmp.Name()); err != nil {
		return "", err
	}
	if err := tmp.Sync(); err != nil {
		return "", err
	}
	if err := os.Rename(tmp.Name(), final); err != nil {
		return "", err
	}
	if df, err := os.Open(dir); err == nil {
		_ = df.Sync()
		_ = df.Close()
	}
	return final, pruneBackups(dir, keep)
}

func checkBackup(path string) error {
	db, err := openSQL(path, "mode=ro", "immutable=1", "_pragma=temp_store(MEMORY)")
	if err != nil {
		return err
	}
	defer db.Close()
	var res string
	if err := db.QueryRow("PRAGMA integrity_check(1)").Scan(&res); err != nil {
		return err
	}
	if res != "ok" {
		return fmt.Errorf("backup is damaged: %s", res)
	}
	return nil
}

func pruneBackups(dir string, keep int) error {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var names []string
	for _, e := range ents {
		if e.Type().IsRegular() && backupFile.MatchString(e.Name()) {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	for _, n := range names[:max(0, len(names)-keep)] {
		if backupFile.FindStringSubmatch(n)[1] == "01" {
			continue
		}
		if err := os.Remove(filepath.Join(dir, n)); err != nil {
			return err
		}
	}
	return nil
}
