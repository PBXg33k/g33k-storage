package store

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func seed(t *testing.T, path string, n int) *Store {
	t.Helper()
	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if err := st.RecordMove("demote", fmt.Sprintf("f%d", i), "a", "b", 1, "h"); err != nil {
			t.Fatal(err)
		}
	}
	return st
}

func opts(dir string, now time.Time) SnapshotOptions {
	return SnapshotOptions{Dir: dir, KeepHourly: 3, KeepDaily: 2, Now: now}
}

var t0 = time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)

func TestSnapshotRestoreRoundTripAndUnchanged(t *testing.T) {
	live, snaps := filepath.Join(t.TempDir(), "state.db"), t.TempDir()
	st := seed(t, live, 10)
	defer st.Close()
	if _, pub, err := Snapshot(live, opts(snaps, t0)); err != nil || !pub {
		t.Fatalf("pub=%v err=%v", pub, err)
	}
	if _, pub, err := Snapshot(live, opts(snaps, t0.Add(time.Hour))); err != nil || pub {
		t.Fatalf("unchanged DB must not be republished: pub=%v err=%v", pub, err)
	}
	dst := filepath.Join(t.TempDir(), "state.db")
	if _, err := Restore(dst, snaps); err != nil {
		t.Fatal(err)
	}
	c, err := IntegrityCheck(dst)
	if err != nil || c.MoveHistory != 10 {
		t.Fatalf("counts=%+v err=%v", c, err)
	}
	if from, err := Restore(dst, snaps); err != nil || from != "" {
		t.Fatalf("existing DB must be left alone: %q %v", from, err)
	}
	for _, d := range []string{filepath.Dir(live), filepath.Dir(dst)} {
		if m, _ := filepath.Glob(filepath.Join(d, ".*-*")); len(m) != 0 {
			t.Fatalf("staging left behind: %v", m)
		}
	}
}

func TestRestoreFallsBackPastCorruptSnapshotsAndFailsWhenNone(t *testing.T) {
	live, snaps := filepath.Join(t.TempDir(), "state.db"), t.TempDir()
	st := seed(t, live, 5)
	defer st.Close()
	var last string
	for i := 0; i < 2; i++ {
		_ = st.RecordMove("x", fmt.Sprint(i), "a", "b", 1, "h")
		p, pub, err := Snapshot(live, opts(snaps, t0.Add(time.Duration(i)*time.Hour)))
		if err != nil || !pub {
			t.Fatal(pub, err)
		}
		last = p
	}
	if err := os.WriteFile(last, []byte("torn"), 0o600); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(t.TempDir(), "state.db")
	from, err := Restore(dst, snaps)
	if err != nil || from == last {
		t.Fatalf("from=%q err=%v", from, err)
	}
	empty := filepath.Join(t.TempDir(), "state.db")
	if _, err := Restore(empty, t.TempDir()); !errors.Is(err, ErrNoSnapshot) {
		t.Fatalf("want ErrNoSnapshot, got %v", err)
	}
	if _, err := os.Stat(empty); !os.IsNotExist(err) {
		t.Fatal("failed restore must not create a DB")
	}
}

func TestRestoreIgnoresInterruptedPublish(t *testing.T) {
	live, snaps := filepath.Join(t.TempDir(), "state.db"), t.TempDir()
	st := seed(t, live, 5)
	defer st.Close()
	good, _, err := Snapshot(live, opts(snaps, t0))
	if err != nil {
		t.Fatal(err)
	}
	h := filepath.Join(snaps, "hourly")
	_ = os.WriteFile(filepath.Join(h, ".tmp-123"), []byte("partial"), 0o600)
	_ = os.WriteFile(filepath.Join(h, "state-20261129T120000Z.db.gz.json"), []byte("{}"), 0o600) // crashed before the DB
	if from, err := Restore(filepath.Join(t.TempDir(), "state.db"), snaps); err != nil || filepath.Base(from) != filepath.Base(good) {
		t.Fatalf("from=%q err=%v", from, err)
	}
}

func TestSnapshotRefusesEmptyMissingAndCorrupt(t *testing.T) {
	live, snaps := filepath.Join(t.TempDir(), "state.db"), t.TempDir()
	st := seed(t, live, 50)
	defer st.Close()
	if _, _, err := Snapshot(live, opts(snaps, t0)); err != nil {
		t.Fatal(err)
	}
	emptyPath := filepath.Join(t.TempDir(), "state.db")
	seed(t, emptyPath, 0).Close()
	if _, _, err := Snapshot(emptyPath, opts(snaps, t0.Add(time.Hour))); err == nil {
		t.Fatal("an empty DB must not replace good snapshots")
	}
	f := opts(snaps, t0.Add(time.Hour))
	f.Force = true
	if _, pub, err := Snapshot(emptyPath, f); err != nil || !pub {
		t.Fatalf("--force must allow it: %v %v", pub, err)
	}
	missing := filepath.Join(t.TempDir(), "state.db")
	if _, _, err := Snapshot(missing, opts(snaps, t0)); err == nil {
		t.Fatal("missing source must fail")
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Fatal("missing source must not be created")
	}
	bad := filepath.Join(t.TempDir(), "state.db")
	seed(t, bad, 4000).Close()
	raw, _ := os.ReadFile(bad)
	for i := len(raw) / 2; i < len(raw)/2+8192; i++ {
		raw[i] = 0xff
	}
	_ = os.WriteFile(bad, raw, 0o600)
	before := len(listSnapshots(snaps))
	if _, _, err := Snapshot(bad, opts(snaps, t0.Add(2*time.Hour))); err == nil {
		t.Fatal("corrupt source must not be published")
	}
	if len(listSnapshots(snaps)) != before {
		t.Fatal("corrupt source left a snapshot behind")
	}
}

func TestSnapshotRetention(t *testing.T) {
	live, snaps := filepath.Join(t.TempDir(), "state.db"), t.TempDir()
	st := seed(t, live, 1)
	defer st.Close()
	for i := 0; i < 8; i++ {
		_ = st.RecordMove("x", fmt.Sprint(i), "a", "b", 1, "h")
		if _, _, err := Snapshot(live, opts(snaps, t0.Add(time.Duration(i)*12*time.Hour))); err != nil {
			t.Fatal(err)
		}
	}
	if h, d := len(snapshotNames(filepath.Join(snaps, "hourly"))), len(snapshotNames(filepath.Join(snaps, "daily"))); h != 3 || d != 2 {
		t.Fatalf("hourly=%d daily=%d", h, d)
	}
	if m, _ := filepath.Glob(filepath.Join(snaps, "*", "*.json")); len(m) != 5 {
		t.Fatalf("orphaned metadata: %v", m)
	}
}

// Two independent handles stand in for heatd and the mover; a snapshot runs alongside.
func TestConcurrentWritersLoseNothingDuringSnapshot(t *testing.T) {
	live, snaps := filepath.Join(t.TempDir(), "state.db"), t.TempDir()
	a := seed(t, live, 0)
	defer a.Close()
	b, err := Open(live)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	const n = 150
	var wg sync.WaitGroup
	errs := make(chan error, 2*n+1)
	for _, st := range []*Store{a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < n; i++ {
				errs <- st.RecordReadBatch([]ReadEvent{{TierID: "t", RelPath: "d/f", RelDir: "d", Count: 1}}, 1000, 168)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _, err := Snapshot(live, opts(snaps, t0))
		errs <- err
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	var reads int64
	if err := a.db.QueryRow(`SELECT read_count FROM file_heat WHERE rel_path='d/f'`).Scan(&reads); err != nil || reads != 2*n {
		t.Fatalf("reads=%d err=%v", reads, err)
	}
	if err := a.QuickCheck(); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotAfterFallbackRestore(t *testing.T) {
	src, snaps := filepath.Join(t.TempDir(), "state.db"), t.TempDir()
	st := seed(t, src, 10)
	defer st.Close()
	if _, _, err := Snapshot(src, opts(snaps, t0)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		_ = st.RecordMove("demote", fmt.Sprint(i), "a", "b", 1, "h")
	}
	newest, _, err := Snapshot(src, opts(snaps, t0.Add(time.Hour)))
	if err != nil {
		t.Fatal(err)
	}
	good, err := os.ReadFile(newest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(newest, []byte("damaged"), 0o600); err != nil {
		t.Fatal(err)
	}
	live := filepath.Join(t.TempDir(), "state.db")
	if _, err := Restore(live, snaps); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(live)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	_ = st2.RecordMove("demote", "new", "a", "b", 1, "h")

	// An intact newest snapshot still guards against a collapsed DB.
	if err := os.WriteFile(newest, good, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Snapshot(live, opts(snaps, t0.Add(2*time.Hour))); err == nil {
		t.Fatal("collapse guard must hold against an intact snapshot")
	}
	// So does one that cannot be read for an unrelated reason.
	if os.Geteuid() != 0 {
		if err := os.Chmod(newest, 0); err != nil {
			t.Fatal(err)
		}
		if _, _, err := Snapshot(live, opts(snaps, t0.Add(2*time.Hour))); err == nil {
			t.Fatal("unreadable snapshot must not weaken the guard")
		}
		_ = os.Chmod(newest, 0o600)
	}
	// A damaged one does not block the DB restored from its predecessor.
	if err := os.WriteFile(newest, []byte("damaged"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, pub, err := Snapshot(live, opts(snaps, t0.Add(2*time.Hour))); err != nil || !pub {
		t.Fatalf("pub=%v err=%v", pub, err)
	}
}

func TestUnchangedDBReplacesDamagedSnapshot(t *testing.T) {
	live, snaps := filepath.Join(t.TempDir(), "state.db"), t.TempDir()
	st := seed(t, live, 5)
	defer st.Close()
	p, _, err := Snapshot(live, opts(snaps, t0))
	if err != nil {
		t.Fatal(err)
	}
	// Both copies of the first snapshot are damaged.
	for _, f := range []string{p, filepath.Join(snaps, "daily", filepath.Base(p))} {
		if err := os.WriteFile(f, []byte("damaged"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, pub, err := Snapshot(live, opts(snaps, t0.Add(time.Hour))); err != nil || !pub {
		t.Fatalf("pub=%v err=%v", pub, err)
	}
}
