package heatd

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/store"
)

func cfgFor(db string, mounts ...string) *config.Config {
	c := &config.Config{DatabasePath: db}
	c.Heat.FlushIntervalSec = 1
	c.Heat.HalfLifeHours = 168
	no := false
	for i, m := range mounts {
		c.Tiers = append(c.Tiers, config.TierConfig{ID: fmt.Sprint("t", i), MountPoint: m, StorageRoot: filepath.Join(m, "storage"), RequireMountPoint: &no})
	}
	return c
}

func TestGuardRefusesDBOnWatchedMount(t *testing.T) {
	mnt := t.TempDir()
	// The DB is outside storage/, yet on the same mount: so prefix filtering cannot help.
	db := filepath.Join(mnt, ".g33k-storage", "state.db")
	if err := os.MkdirAll(filepath.Dir(db), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := CheckDatabaseNotWatched(cfgFor(db, mnt)); err == nil {
		t.Fatal("guard must refuse")
	}
	d := New(cfgFor(db, mnt), nil)
	if err := d.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "same mount") {
		t.Fatalf("Run must refuse before fanotify_init: %v", err)
	}
}

func TestGuardAcceptsOtherMountAndMissingTier(t *testing.T) {
	if err := CheckDatabaseNotWatched(cfgFor("/proc/self/state.db", t.TempDir(), "/nonexistent/tier")); err != nil {
		t.Fatal(err)
	}
}

func TestRequeueKeepsEventsMergesAndCaps(t *testing.T) {
	d := New(cfgFor("/x/state.db"), nil)
	d.pending["a"] = &store.ReadEvent{TierID: "new", RelPath: "a", Count: 1}
	if k := d.requeue([]store.ReadEvent{{TierID: "old", RelPath: "a", Count: 2}, {RelPath: "b", Count: 1}}); k != 2 {
		t.Fatal(k)
	}
	if e := d.pending["a"]; e.Count != 3 || e.TierID != "new" {
		t.Fatalf("%+v", e)
	}
	for i := len(d.pending); i < maxPending; i++ {
		d.pending[fmt.Sprint("p", i)] = &store.ReadEvent{}
	}
	if k := d.requeue([]store.ReadEvent{{RelPath: "overflow", Count: 1}}); k != 0 || len(d.pending) != maxPending {
		t.Fatal("cap not enforced")
	}
}

func TestFlushFailureRequeuesAndRecovers(t *testing.T) {
	db := filepath.Join(t.TempDir(), "state.db")
	bad, err := store.Open(db)
	if err != nil {
		t.Fatal(err)
	}
	bad.Close()
	d := New(cfgFor(db), bad)
	d.cfg.Heat.HalfLifeHours = 168
	d.pending["d/f"] = &store.ReadEvent{TierID: "t", RelPath: "d/f", RelDir: "d", Count: 4}
	d.flush()
	if len(d.pending) != 1 {
		t.Fatal("event lost on failed flush")
	}
	good, err := store.Open(db)
	if err != nil {
		t.Fatal(err)
	}
	defer good.Close()
	d.store = good
	d.flush()
	snap, err := good.LoadHeatSnapshot(time.Now().Unix(), 168)
	if err != nil || snap.FileHeat["d/f"] < 3.9 || len(d.pending) != 0 {
		t.Fatalf("%v %v pending=%d", snap, err, len(d.pending))
	}
}

func locksOn(t *testing.T, path string) int {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile("/proc/locks")
	n := 0
	for _, l := range strings.Split(string(raw), "\n") {
		f := strings.Fields(l)
		if len(f) >= 6 && f[1] == "POSIX" && f[4] == fmt.Sprint(os.Getpid()) && strings.HasSuffix(f[5], fmt.Sprintf(":%d", st.Ino)) {
			n++
		}
	}
	return n
}

// Privileged: real fanotify, real modernc SQLite, two tmpfs mounts. Reading the DB read-only from
// another process must not cost heatd its locks when the DB mount is unwatched, and demonstrably
// does on a watched one (the incident).
func TestFanotifyLockLoss(t *testing.T) {
	if os.Getuid() != 0 || os.Getenv("G33K_PRIVILEGED_TESTS") == "" {
		t.Skip("needs root and G33K_PRIVILEGED_TESTS=1")
	}
	mount := func() string {
		d := t.TempDir()
		if err := unix.Mount("tmpfs", d, "tmpfs", 0, "size=32m"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = unix.Unmount(d, unix.MNT_DETACH) })
		return d
	}
	for _, watched := range []bool{true, false} {
		t.Run(fmt.Sprint("watched=", watched), func(t *testing.T) {
			tier, dbMnt := mount(), mount()
			if watched {
				dbMnt = tier
			}
			db := filepath.Join(dbMnt, "state.db")
			st, err := store.Open(db)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			if locksOn(t, db+"-shm") == 0 {
				t.Fatal("no baseline lock")
			}
			d := New(cfgFor(db, tier), st)
			fan, err := unix.FanotifyInit(unix.FAN_CLASS_NOTIF|unix.FAN_CLOEXEC|unix.FAN_NONBLOCK, unix.O_RDONLY|unix.O_LARGEFILE)
			if err != nil {
				t.Fatal(err)
			}
			defer unix.Close(fan)
			// Mark directly: refreshMarks (correctly) refuses the watched case.
			if err := unix.FanotifyMark(fan, unix.FAN_MARK_ADD|unix.FAN_MARK_MOUNT, unix.FAN_CLOSE_NOWRITE, unix.AT_FDCWD, tier); err != nil {
				t.Fatal(err)
			}
			if out, err := exec.Command("sh", "-c", "cat '"+db+"' '"+db+"-shm' >/dev/null").CombinedOutput(); err != nil {
				t.Fatal(string(out))
			}
			time.Sleep(200 * time.Millisecond)
			buf := make([]byte, 65536)
			if n, err := unix.Read(fan, buf); err == nil {
				d.processBuffer(buf[:n])
			}
			if got := locksOn(t, db+"-shm"); (got == 0) != watched {
				t.Fatalf("watched=%v locks after=%d", watched, got)
			}
		})
	}
}
