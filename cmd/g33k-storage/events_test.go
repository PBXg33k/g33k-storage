package main

import (
	"testing"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/events"
	"github.com/PBXg33k/g33k-storage/internal/planner"
)

func TestProjectionEvent(t *testing.T) {
	snap := func(id string, rank int, used, projected uint64) planner.TierSnapshot {
		return planner.TierSnapshot{Tier: config.TierConfig{ID: id, Rank: rank},
			Usage: btrfs.Usage{TotalBytes: 1000, UsedBytes: used}, ProjectedUsed: projected}
	}
	move := func(src, dst string, size int64, rescue bool) planner.MoveOp {
		return planner.MoveOp{SrcTierID: src, DstTierID: dst, RescueReadOnly: rescue, Group: planner.InodeGroup{Size: size}}
	}
	plan := &planner.Plan{
		Tiers: []planner.TierSnapshot{
			snap("fast", 0, 900, 700),
			snap("slow", 1, 100, 400),
			snap("ro", 2, 500, 500),
			{Tier: config.TierConfig{ID: "gone", Rank: 3}, Missing: true},
		},
		Moves:      []planner.MoveOp{move("fast", "slow", 250, false), move("slow", "fast", 50, false), move("ro", "slow", 100, true)},
		TotalBytes: 400,
	}
	ev := projectionEvent(plan, 3*time.Second)
	want := []events.ProjectedTier{
		{ID: "fast", Rank: 0, TotalBytes: 1000, UsedBytes: 900, ProjectedBytes: 700, InBytes: 50, OutBytes: 250, MovesIn: 1, MovesOut: 1},
		{ID: "slow", Rank: 1, TotalBytes: 1000, UsedBytes: 100, ProjectedBytes: 400, InBytes: 350, OutBytes: 50, MovesIn: 2, MovesOut: 1},
		{ID: "ro", Rank: 2, TotalBytes: 1000, UsedBytes: 500, ProjectedBytes: 500}, // a rescue copy frees nothing
	}
	if ev.PlanMS != 3000 || ev.Moves != 3 || ev.Bytes != 400 || len(ev.Tiers) != len(want) {
		t.Fatalf("%+v", ev)
	}
	for i := range want {
		if ev.Tiers[i] != want[i] {
			t.Errorf("tier %d = %+v, want %+v", i, ev.Tiers[i], want[i])
		}
	}
}
