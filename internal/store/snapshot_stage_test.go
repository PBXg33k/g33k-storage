package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func stages(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range ents {
		if e.IsDir() && (strings.HasPrefix(e.Name(), snapStagePrefix) || strings.HasPrefix(e.Name(), restoreStagePrefix)) {
			out = append(out, e.Name())
		}
	}
	return out
}

func writeFile(t *testing.T, path string, size int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, make([]byte, size), 0o600); err != nil {
		t.Fatal(err)
	}
}

// A snapshot killed by systemd's stop timeout leaves its copy of the DB behind; three of them filled the
// 16G tmpfs on sm1. The next snapshot removes them, and only them.
func TestSnapshotRemovesStaleStagingCopies(t *testing.T) {
	live, snaps := filepath.Join(t.TempDir(), "state.db"), t.TempDir()
	dir := filepath.Dir(live)
	st := seed(t, live, 10)
	defer st.Close()
	writeFile(t, filepath.Join(dir, ".snap-2078800827", "state.db"), 1<<20)
	writeFile(t, filepath.Join(dir, ".snap-3001969754", "state.db"), 1<<20)
	writeFile(t, filepath.Join(dir, ".snap-not-a-dir"), 10)
	writeFile(t, filepath.Join(dir, "keep", "state.db"), 10)

	if n, size := StageSizes(dir); n != 2 || size != 2<<20 {
		t.Fatalf("StageSizes = %d, %d", n, size)
	}
	if _, pub, err := Snapshot(live, opts(snaps, t0)); err != nil || !pub {
		t.Fatalf("pub=%v err=%v", pub, err)
	}
	if s := stages(t, dir); len(s) != 0 {
		t.Fatalf("staging copies left: %v", s)
	}
	for _, p := range []string{".snap-not-a-dir", "keep/state.db"} {
		if _, err := os.Stat(filepath.Join(dir, p)); err != nil {
			t.Fatalf("%s must be kept: %v", p, err)
		}
	}
}

func TestSnapshotCancelledRemovesItsStagingCopy(t *testing.T) {
	live, snaps := filepath.Join(t.TempDir(), "state.db"), t.TempDir()
	st := seed(t, live, 10)
	defer st.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	o := opts(snaps, t0)
	o.Ctx = ctx
	if _, _, err := Snapshot(live, o); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if s := stages(t, filepath.Dir(live)); len(s) != 0 {
		t.Fatalf("staging copy left: %v", s)
	}
	if l := listSnapshots(snaps); len(l) != 0 {
		t.Fatalf("published while cancelled: %v", l)
	}
}

// lateCancel ends once Err has been asked n times, so a snapshot stops in the middle of its copies.
type lateCancel struct {
	context.Context
	n atomic.Int64
}

func (c *lateCancel) Err() error {
	if c.n.Add(-1) < 0 {
		return context.Canceled
	}
	return nil
}

func TestSnapshotStopsMidCopy(t *testing.T) {
	live, snaps := filepath.Join(t.TempDir(), "state.db"), t.TempDir()
	st := seed(t, live, 2000)
	defer st.Close()
	ctx := &lateCancel{Context: context.Background()}
	ctx.n.Store(1)
	o := opts(snaps, t0)
	o.Ctx = ctx
	if _, _, err := Snapshot(live, o); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if s := stages(t, filepath.Dir(live)); len(s) != 0 {
		t.Fatalf("staging copy left: %v", s)
	}
	if l := listSnapshots(snaps); len(l) != 0 {
		t.Fatalf("published while cancelled: %v", l)
	}
}

func TestSnapshotRefusesToFillStagingFileSystem(t *testing.T) {
	live, snaps := filepath.Join(t.TempDir(), "state.db"), t.TempDir()
	st := seed(t, live, 10)
	defer st.Close()
	fi, err := os.Stat(live)
	if err != nil {
		t.Fatal(err)
	}
	const total = 16 << 30
	avail := uint64(fi.Size()) + stageHeadroom(total) - 1
	defer func(f func(string) (uint64, uint64, error)) { statfs = f }(statfs)
	statfs = func(string) (uint64, uint64, error) { return avail, total, nil }

	if _, _, err := Snapshot(live, opts(snaps, t0)); err == nil || !strings.Contains(err.Error(), "not enough space") {
		t.Fatalf("err = %v, want not enough space", err)
	}
	if s := stages(t, filepath.Dir(live)); len(s) != 0 {
		t.Fatalf("staging dir created: %v", s)
	}
	avail += 1 << 30 // the WAL adds a little, so leave room for it
	if _, pub, err := Snapshot(live, opts(snaps, t0)); err != nil || !pub {
		t.Fatalf("with room: pub=%v err=%v", pub, err)
	}
}

func TestRestoreRemovesStaleStagingCopies(t *testing.T) {
	live, snaps := filepath.Join(t.TempDir(), "state.db"), t.TempDir()
	st := seed(t, live, 10)
	if _, _, err := Snapshot(live, opts(snaps, t0)); err != nil {
		t.Fatal(err)
	}
	st.Close()
	dst := filepath.Join(t.TempDir(), "state.db")
	writeFile(t, filepath.Join(filepath.Dir(dst), ".restore-1", "state.db"), 1<<10)
	writeFile(t, filepath.Join(filepath.Dir(dst), ".snap-2", "state.db"), 1<<10)
	if from, err := Restore(dst, snaps); err != nil || from == "" {
		t.Fatalf("from=%q err=%v", from, err)
	}
	if s := stages(t, filepath.Dir(dst)); len(s) != 0 {
		t.Fatalf("staging copies left: %v", s)
	}
}
