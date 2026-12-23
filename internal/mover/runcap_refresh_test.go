package mover_test

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/mover"
	"github.com/PBXg33k/g33k-storage/internal/planner"
)

func TestMaxDurationEndsLikeADrain(t *testing.T) {
	t.Run("moves in progress finish, queued moves are left", func(t *testing.T) {
		cfg, st, _ := makeTestTierEnv(t, []config.TierConfig{
			{ID: "nvme", Rank: 0}, {ID: "ssdpool", Rank: 1}, {ID: "t7-pool", Rank: 2}, {ID: "nfs-ds1813", Rank: 3},
		})
		ops := []planner.MoveOp{
			writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "t7-pool", "m/a1.mkv", 64, false),
			writeTestMoveOp(t, cfg, planner.ActionDemote, "ssdpool", "nfs-ds1813", "m/b1.mkv", 64, false),
			writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "t7-pool", "m/a2.mkv", 64, false),
			writeTestMoveOp(t, cfg, planner.ActionDemote, "ssdpool", "nfs-ds1813", "m/b2.mkv", 64, false),
		}
		var started atomic.Int32
		sum, err := mover.ExecuteWithOptions(context.Background(), cfg, st, &planner.Plan{Moves: ops}, mover.Options{
			MaxDuration: 100 * time.Millisecond,
			BeforeMove: func(ctx context.Context, op planner.MoveOp) {
				started.Add(1)
				time.Sleep(400 * time.Millisecond) // both first moves outlast the cap
			},
		})
		if err != nil {
			t.Fatalf("the time cap is not an error: %v", err)
		}
		if !sum.TimeCapped || sum.Drained || sum.Attempted != 2 || sum.Succeeded != 2 || started.Load() != 2 {
			t.Fatalf("want TimeCapped with the 2 moves in progress finished, got %+v (started %d)", sum, started.Load())
		}
	})

	t.Run("a run that finishes in time is not capped", func(t *testing.T) {
		cfg, st, _ := makeTestTierEnv(t, []config.TierConfig{{ID: "nvme", Rank: 0}, {ID: "t7-pool", Rank: 2}})
		ops := []planner.MoveOp{writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "t7-pool", "m/a.mkv", 64, false)}
		sum, err := mover.ExecuteWithOptions(context.Background(), cfg, st, &planner.Plan{Moves: ops}, mover.Options{MaxDuration: time.Hour})
		if err != nil || sum.TimeCapped || sum.Succeeded != 1 {
			t.Fatalf("sum=%+v err=%v", sum, err)
		}
	})

	t.Run("the cap reached between moves stops dispatch", func(t *testing.T) {
		cfg, st, _ := makeTestTierEnv(t, []config.TierConfig{{ID: "nvme", Rank: 0}, {ID: "t7-pool", Rank: 2}})
		var ops []planner.MoveOp
		for _, p := range []string{"m/1.mkv", "m/2.mkv", "m/3.mkv"} {
			ops = append(ops, writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "t7-pool", p, 64, false))
		}
		sum, err := mover.ExecuteWithOptions(context.Background(), cfg, st, &planner.Plan{Moves: ops}, mover.Options{
			MaxDuration:   100 * time.Millisecond,
			MaxConcurrent: 1,
			BeforeMove:    func(context.Context, planner.MoveOp) { time.Sleep(250 * time.Millisecond) },
		})
		if err != nil || !sum.TimeCapped || sum.Attempted != 1 || sum.Succeeded != 1 {
			t.Fatalf("sum=%+v err=%v", sum, err)
		}
	})
}

// fakeUsage serves usage by mount point and counts the calls per mount point.
type fakeUsage struct {
	mu    sync.Mutex
	used  map[string]uint64
	total uint64
	calls map[string]int
}

func (f *fakeUsage) inspect(mp, _ string) (btrfs.Usage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls[mp]++
	u := f.used[mp]
	return btrfs.Usage{TotalBytes: f.total, UsedBytes: u, FreeBytes: f.total - u}, nil
}

// A failed drain from ssdpool leaves a later move into ssdpool without the room the plan counted on, unless the
// refreshed usage shows that room is there (or no longer there) anyway.
func TestUsageRefreshDuringExecute(t *testing.T) {
	setup := func(t *testing.T, planUsed uint64) (*config.Config, *planner.Plan, func(string) string) {
		cfg, _, _ := makeTestTierEnv(t, []config.TierConfig{
			{ID: "nvme", Rank: 0, HighWatermarkPct: 90, LowWatermarkPct: 80},
			{ID: "ssdpool", Rank: 1, HighWatermarkPct: 90, LowWatermarkPct: 80},
			{ID: "t7-pool", Rank: 2, HighWatermarkPct: 90, LowWatermarkPct: 80},
		})
		// Move 0 (ssdpool -> t7-pool) fails: the destination exists already.
		op0 := writeTestMoveOp(t, cfg, planner.ActionDemote, "ssdpool", "t7-pool", "m/fail_drain.mkv", 50, false)
		op1 := writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "ssdpool", "m/fill.mkv", 40, false)
		writeExisting(t, cfg.Tiers[2].StorageRoot, "m/fail_drain.mkv")
		plan := &planner.Plan{
			Tiers: []planner.TierSnapshot{
				{Tier: cfg.Tiers[0], Usage: btrfs.Usage{TotalBytes: 1000, UsedBytes: 500}},
				{Tier: cfg.Tiers[1], Usage: btrfs.Usage{TotalBytes: 1000, UsedBytes: planUsed}},
				{Tier: cfg.Tiers[2], Usage: btrfs.Usage{TotalBytes: 10000, UsedBytes: 1000}},
			},
			Moves: []planner.MoveOp{op0, op1},
		}
		mp := func(id string) string {
			for _, tc := range cfg.Tiers {
				if tc.ID == id {
					return tc.MountPoint
				}
			}
			t.Fatalf("no tier %s", id)
			return ""
		}
		return cfg, plan, mp
	}

	t.Run("deletions since planning make room", func(t *testing.T) {
		cfg, plan, mp := setup(t, 890) // 890 + 40 > 900: needs the drain
		fu := &fakeUsage{total: 1000, calls: map[string]int{}, used: map[string]uint64{
			mp("ssdpool"): 500, mp("t7-pool"): 1000,
		}}
		sum, err := mover.ExecuteWithOptions(context.Background(), cfg, nil, plan, mover.Options{InspectMount: fu.inspect})
		if err != nil {
			t.Fatal(err)
		}
		if sum.Failed != 1 || sum.Succeeded != 1 || sum.SkippedOther != 0 {
			t.Fatalf("want the fill to run on the refreshed usage, got %+v", sum)
		}
		if fu.calls[mp("ssdpool")] == 0 || fu.calls[mp("nvme")] != 0 {
			t.Fatalf("only destination tiers are refreshed, calls=%v", fu.calls)
		}
	})

	t.Run("new files since planning take the room", func(t *testing.T) {
		cfg, plan, mp := setup(t, 500) // the plan thinks there is room
		fu := &fakeUsage{total: 1000, calls: map[string]int{}, used: map[string]uint64{
			mp("ssdpool"): 890, mp("t7-pool"): 1000,
		}}
		sum, err := mover.ExecuteWithOptions(context.Background(), cfg, nil, plan, mover.Options{InspectMount: fu.inspect})
		if err != nil {
			t.Fatal(err)
		}
		if sum.Failed != 1 || sum.Succeeded != 0 || sum.SkippedOther != 1 {
			t.Fatalf("want the fill skipped once the drain failed, got %+v", sum)
		}
	})

	t.Run("without a refresh the plan's usage is used, as before", func(t *testing.T) {
		cfg, plan, mp := setup(t, 500)
		fu := &fakeUsage{total: 1000, calls: map[string]int{}, used: map[string]uint64{mp("ssdpool"): 890}}
		sum, err := mover.ExecuteWithOptions(context.Background(), cfg, nil, plan, mover.Options{InspectMount: fu.inspect, UsageRefreshEvery: -1})
		if err != nil || sum.Succeeded != 1 || len(fu.calls) != 0 {
			t.Fatalf("sum=%+v err=%v calls=%v", sum, err, fu.calls)
		}
	})

	t.Run("dry runs never refresh", func(t *testing.T) {
		cfg, plan, mp := setup(t, 500)
		fu := &fakeUsage{total: 1000, calls: map[string]int{}, used: map[string]uint64{mp("ssdpool"): 890}}
		if _, err := mover.ExecuteWithOptions(context.Background(), cfg, nil, plan, mover.Options{DryRun: true, InspectMount: fu.inspect}); err != nil || len(fu.calls) != 0 {
			t.Fatalf("err=%v calls=%v", err, fu.calls)
		}
	})

	t.Run("refreshes again while moving", func(t *testing.T) {
		cfg, _, _ := makeTestTierEnv(t, []config.TierConfig{{ID: "nvme", Rank: 0}, {ID: "t7-pool", Rank: 2}})
		var ops []planner.MoveOp
		for _, p := range []string{"m/1.mkv", "m/2.mkv", "m/3.mkv"} {
			ops = append(ops, writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "t7-pool", p, 64, false))
		}
		plan := &planner.Plan{
			Tiers: []planner.TierSnapshot{
				{Tier: cfg.Tiers[0], Usage: btrfs.Usage{TotalBytes: 1 << 20, UsedBytes: 1 << 10}},
				{Tier: cfg.Tiers[1], Usage: btrfs.Usage{TotalBytes: 1 << 20, UsedBytes: 1 << 10}},
			},
			Moves: ops,
		}
		fu := &fakeUsage{total: 1 << 20, calls: map[string]int{}, used: map[string]uint64{}}
		sum, err := mover.ExecuteWithOptions(context.Background(), cfg, nil, plan, mover.Options{
			InspectMount: fu.inspect, UsageRefreshEvery: time.Nanosecond, MaxConcurrent: 1,
		})
		if err != nil || sum.Succeeded != 3 {
			t.Fatalf("sum=%+v err=%v", sum, err)
		}
		if n := fu.calls[cfg.Tiers[1].MountPoint]; n != 3 {
			t.Fatalf("want one refresh before each of the 3 moves, got %d", n)
		}
	})
}

func writeExisting(t *testing.T, root, rel string) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("existing"), 0o644); err != nil {
		t.Fatal(err)
	}
}
