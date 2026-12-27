package mover

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/planner"
	"github.com/PBXg33k/g33k-storage/internal/store"
)

type recheckEnv struct {
	cfg      *config.Config
	st       *store.Store
	src, dst config.TierConfig
}

func newRecheckEnv(t *testing.T) *recheckEnv {
	t.Helper()
	root := t.TempDir()
	no := false
	mk := func(id string, rank int) config.TierConfig {
		mp := filepath.Join(root, id)
		if err := os.MkdirAll(filepath.Join(mp, "storage"), 0o755); err != nil {
			t.Fatal(err)
		}
		return config.TierConfig{ID: id, Rank: rank, MountPoint: mp, StorageRoot: filepath.Join(mp, "storage"),
			FSType: "ext4", RequireMountPoint: &no, HighWatermarkPct: 95, LowWatermarkPct: 85}
	}
	src, dst := mk("nvme", 0), mk("ssdpool", 1)
	st, err := store.Open(filepath.Join(root, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	cfg := &config.Config{
		DatabasePath: filepath.Join(root, "state.db"),
		LockPath:     filepath.Join(root, "mover.lock"),
		Tiers:        []config.TierConfig{src, dst},
		Heat:         config.HeatConfig{HalfLifeHours: 168, PromoteScoreThreshold: 3},
		Mover: config.MoverConfig{
			MinFileAgeMinutes: 1,
			MinDemoteIdleDays: map[int]float64{0: 7},
		},
	}
	return &recheckEnv{cfg: cfg, st: st, src: src, dst: dst}
}

// demote writes rel on the source tier, last touched age ago, and returns the demotion the planner would plan.
func (e *recheckEnv) demote(t *testing.T, rel string, age time.Duration) planner.MoveOp {
	t.Helper()
	p := filepath.Join(e.src.StorageRoot, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("0123456789"), 0o644); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-age)
	if err := os.Chtimes(p, old, old); err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(p)
	if err != nil {
		t.Fatal(err)
	}
	sys := info.Sys().(*syscall.Stat_t)
	return planner.MoveOp{Kind: planner.ActionDemote, SrcTierID: e.src.ID, DstTierID: e.dst.ID, Group: planner.InodeGroup{
		TierID: e.src.ID, Dev: sys.Dev, Ino: sys.Ino, Nlink: sys.Nlink, Size: info.Size(),
		AtimeSec: sys.Atim.Sec, AtimeNsec: sys.Atim.Nsec, MtimeSec: sys.Mtim.Sec, MtimeNsec: sys.Mtim.Nsec,
		Mode: uint32(info.Mode().Perm()), RelPaths: []string{rel}, MinRank: 0, MaxRank: 1,
	}}
}

func (e *recheckEnv) check(op planner.MoveOp) error {
	return recheckSource(e.cfg, e.st, e.src, e.dst, op, time.Now().Unix())
}

func wantStale(t *testing.T, err error, reason string) {
	t.Helper()
	if !isStale(err) {
		t.Fatalf("want a stale source error (%s), got %v", reason, err)
	}
	if !strings.Contains(err.Error(), reason) {
		t.Fatalf("want reason %q, got %v", reason, err)
	}
}

func TestRecheckSource(t *testing.T) {
	const old = 30 * 24 * time.Hour

	t.Run("unchanged", func(t *testing.T) {
		e := newRecheckEnv(t)
		if err := e.check(e.demote(t, "m/a.mkv", old)); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("gone", func(t *testing.T) {
		e := newRecheckEnv(t)
		op := e.demote(t, "m/a.mkv", old)
		_ = os.Remove(filepath.Join(e.src.StorageRoot, "m/a.mkv"))
		wantStale(t, e.check(op), "gone")
	})

	t.Run("modified", func(t *testing.T) {
		e := newRecheckEnv(t)
		op := e.demote(t, "m/a.mkv", old)
		p := filepath.Join(e.src.StorageRoot, "m/a.mkv")
		if err := os.WriteFile(p, []byte("01234567890123"), 0o644); err != nil {
			t.Fatal(err)
		}
		o := time.Now().Add(-old)
		_ = os.Chtimes(p, o, o)
		wantStale(t, e.check(op), "modified")
	})

	t.Run("replaced", func(t *testing.T) {
		e := newRecheckEnv(t)
		op := e.demote(t, "m/a.mkv", old)
		p := filepath.Join(e.src.StorageRoot, "m/a.mkv")
		keep := filepath.Join(e.src.StorageRoot, "m/keep")
		if err := os.Link(p, keep); err != nil { // hold the old inode so the new file cannot reuse its number
			t.Fatal(err)
		}
		_ = os.Remove(p)
		if err := os.WriteFile(p, []byte("0123456789"), 0o644); err != nil {
			t.Fatal(err)
		}
		wantStale(t, e.check(op), "replaced")
	})

	t.Run("new hardlink", func(t *testing.T) {
		e := newRecheckEnv(t)
		op := e.demote(t, "m/a.mkv", old)
		if err := os.Link(filepath.Join(e.src.StorageRoot, "m/a.mkv"), filepath.Join(e.src.StorageRoot, "m/b.mkv")); err != nil {
			t.Fatal(err)
		}
		wantStale(t, e.check(op), "link count")
	})

	t.Run("rule now keeps the file on the source", func(t *testing.T) {
		e := newRecheckEnv(t)
		op := e.demote(t, "pinned/a.mkv", old)
		e.cfg.Rules = []config.PathRule{{Name: "pin", PathPrefixes: []string{"pinned/"}, MinTierRank: 0, MaxTierRank: 0}}
		wantStale(t, e.check(op), "rules now allow ranks 0-0")
	})

	t.Run("a move toward the allowed ranks is kept", func(t *testing.T) {
		if !rankMoveAllowed(4, 3, 0, 1) || rankMoveAllowed(1, 2, 0, 1) || !rankMoveAllowed(0, 1, 0, 1) || rankMoveAllowed(2, 2, 0, 1) {
			t.Fatal("rankMoveAllowed")
		}
	})

	t.Run("read since the plan: heat", func(t *testing.T) {
		e := newRecheckEnv(t)
		op := e.demote(t, "m/a.mkv", old)
		now := time.Now().Unix()
		if err := e.st.RecordReadBatch([]store.ReadEvent{{TierID: "nvme", RelPath: "m/a.mkv", RelDir: "m", Count: 5}}, now, 168); err != nil {
			t.Fatal(err)
		}
		wantStale(t, e.check(op), "heat")
	})

	t.Run("read since the plan: idle_source heat", func(t *testing.T) {
		e := newRecheckEnv(t)
		e.cfg.Mover.IdleSource = config.IdleSourceHeat
		op := e.demote(t, "m/a.mkv", old)
		if err := e.st.RecordReadBatch([]store.ReadEvent{{TierID: "nvme", RelPath: "m/a.mkv", RelDir: "m", Count: 1}}, time.Now().Unix(), 168); err != nil {
			t.Fatal(err)
		}
		wantStale(t, e.check(op), "idle")
	})

	t.Run("read since the plan: atime", func(t *testing.T) {
		e := newRecheckEnv(t)
		op := e.demote(t, "m/a.mkv", old)
		p := filepath.Join(e.src.StorageRoot, "m/a.mkv")
		_ = os.Chtimes(p, time.Now(), time.Unix(op.Group.MtimeSec, op.Group.MtimeNsec))
		wantStale(t, e.check(op), "idle")

		// idle_source heat ignores atime.
		e.cfg.Mover.IdleSource = config.IdleSourceHeat
		if err := e.check(op); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("emergency demotion skips the idle check", func(t *testing.T) {
		e := newRecheckEnv(t)
		op := e.demote(t, "m/a.mkv", 24*time.Hour)
		wantStale(t, e.check(op), "idle")
		op.Emergency = true
		if err := e.check(op); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("promotions skip the heat and idle checks", func(t *testing.T) {
		e := newRecheckEnv(t)
		op := e.demote(t, "m/a.mkv", time.Hour)
		op.Kind = planner.ActionPromote
		if err := e.check(op); err != nil {
			t.Fatal(err)
		}
	})
}

// A stale move is skipped, not failed: nothing is copied, the source stays and the run goes on.
func TestExecuteSkipsStaleMoves(t *testing.T) {
	e := newRecheckEnv(t)
	gone := e.demote(t, "m/gone.mkv", 30*24*time.Hour)
	_ = os.Remove(filepath.Join(e.src.StorageRoot, "m/gone.mkv"))
	changed := e.demote(t, "m/changed.mkv", 30*24*time.Hour)
	if err := os.WriteFile(filepath.Join(e.src.StorageRoot, "m/changed.mkv"), []byte("new content!"), 0o644); err != nil {
		t.Fatal(err)
	}
	ok := e.demote(t, "m/ok.mkv", 30*24*time.Hour)

	plan := &planner.Plan{Moves: []planner.MoveOp{gone, changed, ok}}
	sum, err := ExecuteWithOptions(context.Background(), e.cfg, e.st, plan, Options{
		MaxConcurrent: 1, UsageRefreshEvery: -1, VerifyTier: func(config.TierConfig) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if sum.SkippedStale != 2 || sum.SkippedOther != 2 || sum.Failed != 0 || sum.Succeeded != 1 {
		t.Fatalf("want 2 stale skips and 1 move, got %+v", sum)
	}
	if _, err := os.Stat(filepath.Join(e.src.StorageRoot, "m/changed.mkv")); err != nil {
		t.Fatalf("a changed source must stay where it is: %v", err)
	}
	if _, err := os.Stat(filepath.Join(e.dst.StorageRoot, "m/changed.mkv")); !os.IsNotExist(err) {
		t.Fatalf("nothing may be copied for a stale move: %v", err)
	}
	if _, err := os.Stat(filepath.Join(e.dst.StorageRoot, "m/ok.mkv")); err != nil {
		t.Fatalf("the unchanged file must move: %v", err)
	}
}
