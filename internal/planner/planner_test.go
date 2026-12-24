package planner_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/planner"
	"github.com/PBXg33k/g33k-storage/internal/store"
)

const floor = 4096

// env is a pool of temp-dir tiers with made-up capacities. Tier IDs are "t<rank>" unless added explicitly.
type env struct {
	t     *testing.T
	root  string
	cfg   *config.Config
	usage map[string]btrfs.Usage
	st    *store.Store
	opts  planner.Options
}

const (
	roomy = 10 // percent used
	tight = 95 // above the 90% high watermark: demotes, refuses new files
	total = 1 << 30
)

func newEnv(t *testing.T) *env {
	root := t.TempDir()
	return &env{t: t, root: root, usage: map[string]btrfs.Usage{}, cfg: &config.Config{
		DatabasePath: filepath.Join(root, "state.db"),
		LockPath:     filepath.Join(root, "mover.lock"),
		Mover: config.MoverConfig{
			MinFileAgeMinutes: 1,
			MinDemoteIdleDays: map[int]float64{0: 7, 1: 7, 2: 7, 3: 7},
		},
		Heat: config.HeatConfig{PromoteTargetRank: 1},
	}}
}

func (e *env) tier(id string, rank int, usedPct uint64, minFile string) *config.TierConfig {
	mp := filepath.Join(e.root, id)
	if err := os.MkdirAll(filepath.Join(mp, "storage"), 0o755); err != nil {
		e.t.Fatal(err)
	}
	no := false
	e.cfg.Tiers = append(e.cfg.Tiers, config.TierConfig{
		ID: id, Rank: rank, MountPoint: mp, FSType: "ext4", RequireMountPoint: &no,
		HighWatermarkPct: 90, LowWatermarkPct: 50, MinFileSize: minFile,
	})
	used := uint64(total) / 100 * usedPct
	e.usage[mp] = btrfs.Usage{TotalBytes: total, UsedBytes: used, FreeBytes: total - used}
	return &e.cfg.Tiers[len(e.cfg.Tiers)-1]
}

func (e *env) file(tier, rel string, size int64, idleDays int) string {
	p := filepath.Join(e.root, tier, "storage", rel)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		e.t.Fatal(err)
	}
	if err := os.WriteFile(p, make([]byte, size), 0o644); err != nil {
		e.t.Fatal(err)
	}
	ts := time.Now().Add(-time.Duration(idleDays) * 24 * time.Hour)
	if err := os.Chtimes(p, ts, ts); err != nil {
		e.t.Fatal(err)
	}
	return p
}

func (e *env) heat(rel string, score int64) {
	e.openStore()
	if err := e.st.RecordReadBatch([]store.ReadEvent{
		{TierID: "x", RelPath: rel, RelDir: filepath.Dir(rel), Count: score},
	}, time.Now().Unix(), 168); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) openStore() {
	if e.st == nil {
		st, err := store.Open(e.cfg.DatabasePath)
		if err != nil {
			e.t.Fatal(err)
		}
		e.t.Cleanup(func() { _ = st.Close() })
		e.st = st
	}
}

func (e *env) plan() *planner.Plan {
	e.t.Helper()
	if err := e.cfg.NormalizeAndValidate(); err != nil {
		e.t.Fatal(err)
	}
	opts := e.opts
	opts.InspectMount = func(mp, _ string) (btrfs.Usage, error) { return e.usage[mp], nil }
	p, err := planner.BuildPlanWithOptions(context.Background(), e.cfg, e.st, opts)
	if err != nil {
		e.t.Fatal(err)
	}
	return p
}

func wantMoves(t *testing.T, p *planner.Plan, want ...string) {
	t.Helper()
	var got []string
	for _, m := range p.Moves {
		got = append(got, fmt.Sprintf("%s %s %s->%s", m.Kind, m.Group.RelPaths[0], m.SrcTierID, m.DstTierID))
	}
	sort.Strings(got)
	sort.Strings(want)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("moves:\n  %s\nwant:\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}

func wantStats(t *testing.T, p *planner.Plan, tier string, want planner.MinFileSizeStats) {
	t.Helper()
	for _, s := range p.Tiers {
		if s.Tier.ID != tier {
			continue
		}
		if s.MinFileSize == nil {
			t.Fatalf("tier %s has no min_file_size stats", tier)
		}
		if *s.MinFileSize != want {
			t.Fatalf("tier %s stats = %+v, want %+v", tier, *s.MinFileSize, want)
		}
		return
	}
	t.Fatalf("no tier %s", tier)
}

func TestMinFileSizeDemotionBoundary(t *testing.T) {
	e := newEnv(t)
	e.tier("t3", 3, tight, "")
	e.tier("t4", 4, roomy, "4KiB")
	e.file("t3", "coldest-tiny", 1, 400) // first in eviction order: must not block the rest
	e.file("t3", "below", floor-1, 30)
	e.file("t3", "equal", floor, 30)
	e.file("t3", "above", floor+1, 30)
	e.file("t3", "empty", 0, 30) // never demoted, so never counted
	p := e.plan()
	wantMoves(t, p, "demote equal t3->t4", "demote above t3->t4")
	wantStats(t, p, "t4", planner.MinFileSizeStats{HeldFiles: 2, HeldBytes: floor})
}

func TestMinFileSizeUnsetIsUnlimited(t *testing.T) {
	for _, minFile := range []string{"", "0"} {
		e := newEnv(t)
		e.tier("t3", 3, tight, minFile)
		e.tier("t4", 4, roomy, minFile)
		e.file("t3", "one-byte", 1, 30)
		p := e.plan()
		wantMoves(t, p, "demote one-byte t3->t4")
		for _, s := range p.Tiers {
			if s.MinFileSize != nil {
				t.Fatalf("min_file_size %q must not produce stats", minFile)
			}
		}
	}
}

func TestMinFileSizeDemotionFallsThrough(t *testing.T) {
	t.Run("next rank", func(t *testing.T) {
		e := newEnv(t)
		e.tier("t0", 0, tight, "")
		e.tier("t1", 1, roomy, "4KiB")
		e.tier("t2", 2, roomy, "")
		e.file("t0", "small", 100, 30)
		e.file("t0", "big", floor, 30)
		p := e.plan()
		wantMoves(t, p, "demote small t0->t2", "demote big t0->t1")
		wantStats(t, p, "t1", planner.MinFileSizeStats{ReroutedFiles: 1, ReroutedBytes: 100})
	})
	t.Run("same rank", func(t *testing.T) {
		e := newEnv(t)
		e.tier("t0", 0, tight, "")
		e.tier("a", 1, roomy, "4KiB")
		e.tier("b", 1, roomy, "")
		e.file("t0", "small", 100, 30)
		wantMoves(t, e.plan(), "demote small t0->b")
	})
	t.Run("full tier is not blamed on the minimum", func(t *testing.T) {
		e := newEnv(t)
		e.tier("t0", 0, tight, "")
		e.tier("t4", 4, tight, "4KiB")
		e.file("t0", "small", 100, 30)
		p := e.plan()
		wantMoves(t, p)
		wantStats(t, p, "t4", planner.MinFileSizeStats{})
	})
}

func TestMinFileSizeEmergencyBypassHonoursMinimum(t *testing.T) {
	e := newEnv(t)
	e.tier("t3", 3, tight, "").MinFreeBytes = "512MiB"
	e.tier("t4", 4, roomy, "4KiB")
	e.file("t3", "small", floor-1, 1) // too young for a normal demotion
	e.file("t3", "big", floor, 1)
	p := e.plan()
	wantMoves(t, p, "demote big t3->t4")
	if !strings.Contains(p.Moves[0].Reason, "age bypass") {
		t.Fatalf("expected emergency bypass, got %q", p.Moves[0].Reason)
	}
	wantStats(t, p, "t4", planner.MinFileSizeStats{HeldFiles: 1, HeldBytes: floor - 1})
}

func TestMinFileSizePolicyMoves(t *testing.T) {
	rule := func(lo, hi int) []config.PathRule {
		return []config.PathRule{{Name: "r", PathPrefixes: []string{"x/"}, MinTierRank: lo, MaxTierRank: hi}}
	}
	t.Run("downward tries the next rank", func(t *testing.T) {
		e := newEnv(t)
		e.cfg.Rules = rule(2, 4)
		e.tier("t0", 0, roomy, "")
		e.tier("t2", 2, roomy, "4KiB")
		e.tier("t3", 3, roomy, "")
		e.file("t0", "x/small", 100, 30)
		e.file("t0", "x/big", floor, 30)
		p := e.plan()
		wantMoves(t, p, "policy-align x/small t0->t3", "policy-align x/big t0->t2")
	})
	t.Run("downward prefers accepting tier, then holds without looping", func(t *testing.T) {
		e := newEnv(t)
		e.cfg.Rules = rule(2, 4)
		e.tier("t0", 0, tight, "") // also above watermark: evaluated by policy and demotion, counted once
		e.tier("t2", 2, tight, "")
		e.tier("t4", 4, roomy, "4KiB")
		e.file("t0", "x/small", 100, 30)
		e.file("t0", "x/big", floor, 30)
		p := e.plan()
		wantMoves(t, p, "policy-align x/big t0->t4")
		wantStats(t, p, "t4", planner.MinFileSizeStats{HeldFiles: 1, HeldBytes: 100})
	})
	t.Run("upward tries the next faster rank", func(t *testing.T) {
		e := newEnv(t)
		e.cfg.Rules = rule(0, 2)
		e.tier("t1", 1, roomy, "")
		e.tier("t2", 2, roomy, "4KiB")
		e.tier("t4", 4, roomy, "")
		e.file("t4", "x/small", 100, 30)
		e.file("t4", "x/equal", floor, 30)
		wantMoves(t, e.plan(), "policy-align x/small t4->t1", "policy-align x/equal t4->t2")
	})
	t.Run("zero-byte file is below any minimum", func(t *testing.T) {
		e := newEnv(t)
		e.cfg.Rules = rule(4, 4)
		e.tier("t0", 0, roomy, "")
		e.tier("t4", 4, roomy, "1B")
		e.file("t0", "x/empty", 0, 30)
		p := e.plan()
		wantMoves(t, p)
		wantStats(t, p, "t4", planner.MinFileSizeStats{HeldFiles: 1})
	})
}

func TestMinFileSizePromotion(t *testing.T) {
	e := newEnv(t)
	e.tier("t1", 1, roomy, "4KiB")
	e.tier("t2", 2, roomy, "")
	e.tier("t4", 4, roomy, "4KiB")
	e.file("t4", "small", 100, 30)
	e.file("t4", "equal", floor, 30)
	e.file("t4", "cold-small", 50, 400)
	e.heat("small", 4)
	e.heat("equal", 4)
	p := e.plan()
	// Small files already on t4 still promote by heat; cold ones stay put.
	wantMoves(t, p, "promote small t4->t2", "promote equal t4->t1")
	wantStats(t, p, "t1", planner.MinFileSizeStats{ReroutedFiles: 1, ReroutedBytes: 100})
	wantStats(t, p, "t4", planner.MinFileSizeStats{ExistingFiles: 2, ExistingBytes: 150})
}

func TestMinFileSizeExistingSmallFilesNotRecalled(t *testing.T) {
	e := newEnv(t)
	e.tier("t0", 0, roomy, "")
	e.tier("t3", 3, roomy, "")
	e.tier("t4", 4, roomy, "4KiB")
	e.file("t4", "a", 1, 400)
	e.file("t4", "b", floor-1, 1)
	e.file("t4", "c", floor, 400)
	p := e.plan()
	wantMoves(t, p)
	wantStats(t, p, "t4", planner.MinFileSizeStats{ExistingFiles: 2, ExistingBytes: floor})
}

func recallEnv(t *testing.T) *env {
	e := newEnv(t)
	e.tier("t0", 0, roomy, "")
	e.tier("t2", 2, roomy, "")
	e.tier("t3", 3, roomy, "")
	e.tier("t4", 4, roomy, "4KiB").RecallSmallFiles = true
	return e
}

func TestRecallSmallFiles(t *testing.T) {
	e := recallEnv(t)
	e.cfg.Rules = []config.PathRule{
		{Name: "fast", PathPrefixes: []string{"fast/"}, MinTierRank: 0, MaxTierRank: 4},
		{Name: "pinned", PathPrefixes: []string{"pinned/"}, MinTierRank: 4, MaxTierRank: 4},
		{Name: "capped", PathPrefixes: []string{"capped/"}, MinTierRank: 0, MaxTierRank: 2},
	}
	e.file("t4", "below", floor-1, 400)
	e.file("t4", "equal", floor, 400)
	e.file("t4", "empty", 0, 400)
	e.file("t4", "recent", 10, 0)
	e.file("t4", "pinned/small", 10, 400) // rule allows no other tier
	e.file("t4", "capped/small", 10, 400) // ordinary policy move wins and is not a recall
	link := e.file("t4", "outside-link", 10, 400)
	if err := os.Link(link, filepath.Join(e.root, "outside")); err != nil {
		t.Fatal(err)
	}
	multi := e.file("t4", "multi", 20, 400)
	if err := os.Link(multi, multi+"-2"); err != nil {
		t.Fatal(err)
	}
	p := e.plan()
	wantMoves(t, p, "recall below t4->t3", "recall multi t4->t3", "policy-align capped/small t4->t2")
	wantStats(t, p, "t4", planner.MinFileSizeStats{
		ExistingFiles: 7, ExistingBytes: floor - 1 + 4*10 + 20,
		RecallFiles: 2, RecallBytes: floor - 1 + 20,
	})
}

func TestRecallDestinations(t *testing.T) {
	t.Run("full tier is skipped", func(t *testing.T) {
		e := recallEnv(t)
		e.usage[e.cfg.Tiers[2].MountPoint] = btrfs.Usage{TotalBytes: 100, UsedBytes: 95} // t3 full
		e.file("t4", "small", 10, 400)
		wantMoves(t, e.plan(), "recall small t4->t2")
	})
	t.Run("nothing fits", func(t *testing.T) {
		e := newEnv(t)
		e.tier("t3", 3, tight, "")
		e.tier("t4", 4, roomy, "4KiB").RecallSmallFiles = true
		e.file("t4", "small", 10, 400)
		wantMoves(t, e.plan())
	})
	t.Run("uses room made by demotions, and is planned after them", func(t *testing.T) {
		e := newEnv(t)
		e.tier("t3", 3, tight, "")
		e.usage[e.cfg.Tiers[0].MountPoint] = btrfs.Usage{TotalBytes: 100000, UsedBytes: 96000}
		e.cfg.Tiers[0].HighWatermarkPct, e.cfg.Tiers[0].LowWatermarkPct = 95, 90
		e.tier("t4", 4, roomy, "4KiB").RecallSmallFiles = true
		e.file("t3", "big", 8000, 400)
		e.file("t4", "small", 10, 400)
		p := e.plan()
		wantMoves(t, p, "demote big t3->t4", "recall small t4->t3")
		if p.Moves[1].Kind != planner.ActionRecall {
			t.Fatal("recall must come after demotions")
		}
	})
	t.Run("any tier, never onto one that refuses the size", func(t *testing.T) {
		e := newEnv(t)
		e.tier("t0", 0, roomy, "")
		e.tier("t1", 1, roomy, "2KiB")
		e.tier("t2", 2, roomy, "4KiB").RecallSmallFiles = true
		e.file("t2", "tiny", 10, 400)
		e.file("t2", "mid", 3000, 400)
		wantMoves(t, e.plan(), "recall tiny t2->t0", "recall mid t2->t1")
	})
	t.Run("read-only kernel state", func(t *testing.T) {
		e := recallEnv(t)
		mp := e.cfg.Tiers[3].MountPoint
		u := e.usage[mp]
		u.KernelReadOnly = true
		e.usage[mp] = u
		e.file("t4", "small", 10, 400)
		wantMoves(t, e.plan())
	})
	t.Run("hot file promotes normally", func(t *testing.T) {
		e := recallEnv(t)
		e.file("t4", "small", 10, 400)
		e.heat("small", 4)
		p := e.plan()
		wantMoves(t, p, "promote small t4->t2")
		wantStats(t, p, "t4", planner.MinFileSizeStats{ExistingFiles: 1, ExistingBytes: 10})
	})
}

func TestRecallStableOnNextPass(t *testing.T) {
	e := newEnv(t)
	e.tier("t3", 3, tight, "") // wants to demote
	e.tier("t4", 4, roomy, "4KiB").RecallSmallFiles = true
	e.file("t3", "was-recalled", 10, 400)
	wantMoves(t, e.plan()) // cannot bounce back
}

func TestRecallLimits(t *testing.T) {
	t.Run("file cap, smallest first", func(t *testing.T) {
		e := recallEnv(t)
		e.cfg.Mover.MaxRecallFilesPerRun = 2
		e.file("t4", "c", 30, 400)
		e.file("t4", "a", 10, 400)
		e.file("t4", "b", 20, 400)
		wantMoves(t, e.plan(), "recall a t4->t3", "recall b t4->t3")
	})
	t.Run("demotions cannot starve recalls, total stays capped", func(t *testing.T) {
		e := newEnv(t)
		e.cfg.Mover.MaxBytesPerRun = "10000B"
		e.tier("t2", 2, tight, "")
		e.tier("t3", 3, roomy, "")
		e.tier("t4", 4, roomy, "4KiB").RecallSmallFiles = true
		e.file("t2", "d1", 9000, 400)
		e.file("t2", "d2", 600, 400)
		e.file("t4", "r1", 400, 400)
		e.file("t4", "r2", 500, 400)
		p := e.plan()
		wantMoves(t, p, "demote d1 t2->t3", "recall r1 t4->t3", "recall r2 t4->t3")
		if p.TotalBytes > 10000 {
			t.Fatalf("planned %d bytes", p.TotalBytes)
		}
	})
	t.Run("option off reserves nothing", func(t *testing.T) {
		e := newEnv(t)
		e.cfg.Mover.MaxBytesPerRun = "10000B"
		e.tier("t2", 2, tight, "")
		e.tier("t3", 3, roomy, "")
		e.tier("t4", 4, roomy, "4KiB")
		e.file("t2", "d1", 9000, 400)
		e.file("t2", "d2", 1000, 400)
		e.file("t4", "r1", 400, 400)
		wantMoves(t, e.plan(), "demote d1 t2->t3", "demote d2 t2->t3")
	})
}

func TestWholeBacklogIgnoresRunLimits(t *testing.T) {
	e := newEnv(t)
	e.cfg.Mover.MaxBytesPerRun = "10000B"
	e.cfg.Mover.MaxRecallFilesPerRun = 1
	e.tier("t2", 2, tight, "")
	e.tier("t3", 3, roomy, "")
	e.tier("t4", 4, roomy, "4KiB").RecallSmallFiles = true
	e.file("t2", "d1", 9000, 400)
	e.file("t2", "d2", 6000, 400)
	e.file("t4", "r1", 400, 400)
	e.file("t4", "r2", 500, 400)
	if p := e.plan(); p.TotalBytes > 10000 || len(p.Moves) != 2 {
		t.Fatalf("one run: %d move(s), %d bytes", len(p.Moves), p.TotalBytes)
	}

	e.opts.WholeBacklog = true
	p := e.plan()
	wantMoves(t, p, "demote d1 t2->t3", "demote d2 t2->t3", "recall r1 t4->t3", "recall r2 t4->t3")
	used := map[string]uint64{}
	for _, s := range p.Tiers {
		used[s.Tier.ID] = s.ProjectedUsed - s.Usage.UsedBytes
		if s.Tier.ID == "t4" || s.Tier.ID == "t2" {
			used[s.Tier.ID] = s.Usage.UsedBytes - s.ProjectedUsed
		}
	}
	if used["t2"] != 15000 || used["t3"] != 15900 || used["t4"] != 900 {
		t.Fatalf("projected changes %v", used)
	}
}

func TestEnableRecall(t *testing.T) {
	e := newEnv(t)
	e.tier("t3", 3, roomy, "")
	e.tier("t4", 4, roomy, "4KiB")
	if err := planner.EnableRecall(e.cfg, nil); err != nil || e.cfg.Tiers[1].RecallSmallFiles {
		t.Fatalf("no specs must change nothing: %v", err)
	}
	if err := planner.EnableRecall(e.cfg, []string{"4"}); err != nil || !e.cfg.Tiers[1].RecallSmallFiles {
		t.Fatalf("rank spec must enable recall: %v", err)
	}
	if err := planner.EnableRecall(e.cfg, []string{"t3"}); err == nil {
		t.Fatal("tier without min_file_size must be rejected")
	}
	if err := planner.EnableRecall(e.cfg, []string{"nope"}); err == nil {
		t.Fatal("unknown tier must be rejected")
	}
}

func TestMinFileSizeHardlinks(t *testing.T) {
	e := newEnv(t)
	e.tier("t3", 3, tight, "")
	e.tier("t4", 4, roomy, "4KiB")
	for rel, size := range map[string]int64{"small": floor - 1, "big": floor} {
		p := e.file("t3", rel, size, 30)
		if err := os.Link(p, p+"-link"); err != nil {
			t.Fatal(err)
		}
	}
	p := e.plan()
	// Two links to a 4095-byte inode do not add up to the minimum, and count as one file.
	wantMoves(t, p, "demote big t3->t4")
	if n := len(p.Moves[0].Group.RelPaths); n != 2 {
		t.Fatalf("expected both links moved together, got %d", n)
	}
	wantStats(t, p, "t4", planner.MinFileSizeStats{HeldFiles: 1, HeldBytes: floor - 1})
}

func TestConflictingHardlinkRulesStayPut(t *testing.T) {
	e := newEnv(t)
	e.cfg.Rules = []config.PathRule{
		{Name: "fast", PathPrefixes: []string{"fast/"}, MinTierRank: 0, MaxTierRank: 1},
		{Name: "slow", PathPrefixes: []string{"slow/"}, MinTierRank: 2, MaxTierRank: 4},
	}
	e.tier("t0", 0, roomy, "")
	e.tier("t1", 1, roomy, "")
	e.tier("t2", 2, roomy, "")
	e.tier("t3", 3, roomy, "")
	for _, tier := range []string{"t0", "t3"} {
		src := e.file(tier, "fast/"+tier, 100, 30)
		dst := filepath.Join(e.root, tier, "storage/slow", tier)
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(src, dst); err != nil {
			t.Fatal(err)
		}
	}
	wantMoves(t, e.plan()) // empty rank range [2..1]: nothing moves in either direction
}

func TestMinFileSizeIgnoresShadowedAndBudgetedOutFiles(t *testing.T) {
	e := newEnv(t)
	e.cfg.Mover.MaxBytesPerRun = "100B"
	e.tier("t0", 0, tight, "")
	e.tier("t1", 1, roomy, "4KiB")
	e.tier("t2", 2, roomy, "")
	e.file("t0", "shadowed", 10, 30)
	e.file("t2", "shadowed", 10, 30)
	e.file("t0", "over-budget", 200, 30)
	p := e.plan()
	wantMoves(t, p)
	wantStats(t, p, "t1", planner.MinFileSizeStats{})
}

func TestMinFileSizeDoesNotCountShadowedFilesAsHeld(t *testing.T) {
	e := newEnv(t)
	e.tier("t3", 3, tight, "")
	e.tier("t4", 4, roomy, "4KiB")
	e.file("t3", "shadowed", 10, 30)
	e.file("t4", "shadowed", 10, 30)
	wantStats(t, e.plan(), "t4", planner.MinFileSizeStats{ExistingFiles: 1, ExistingBytes: 10})
}

func TestRecallRespectsMaxTierRank(t *testing.T) {
	e := recallEnv(t)
	e.cfg.Rules = []config.PathRule{{Name: "r", PathPrefixes: []string{"x/"}, MinTierRank: 2, MaxTierRank: 2}}
	e.usage[e.cfg.Tiers[1].MountPoint] = btrfs.Usage{TotalBytes: 100, UsedBytes: 95} // t2 full
	e.file("t4", "x/small", 10, 400)
	wantMoves(t, e.plan()) // must not land on t3, which the rule excludes
}

// smallTier is a tier of 100 KiB, so 1% is 1 KiB and a few small files move it by whole percents.
// Watermarks: high 90, low 50 (promote ceiling defaults to low).
func (e *env) smallTier(id string, rank int, usedPct uint64) *config.TierConfig {
	tc := e.tier(id, rank, 0, "")
	const sz = 100 << 10
	used := uint64(sz) / 100 * usedPct
	e.usage[tc.MountPoint] = btrfs.Usage{TotalBytes: sz, UsedBytes: used, FreeBytes: sz - used}
	return tc
}

func projectedPct(t *testing.T, p *planner.Plan, tier string) float64 {
	t.Helper()
	for _, s := range p.Tiers {
		if s.Tier.ID == tier {
			return s.ProjectedUsedPct
		}
	}
	t.Fatalf("no tier %s", tier)
	return 0
}

const kib = 1 << 10

func TestPromotionsStopAtLowWatermark(t *testing.T) {
	e := newEnv(t)
	e.smallTier("t1", 1, 45)
	e.smallTier("t2", 2, 10)
	e.file("t2", "fits", 4*kib, 30)    // 45% -> 49%
	e.file("t2", "too-big", 6*kib, 30) // would end at 55%, above the low watermark 50
	e.heat("fits", 4)
	e.heat("too-big", 5) // hotter, tried first
	p := e.plan()
	wantMoves(t, p, "promote fits t2->t1")
	if pct := projectedPct(t, p, "t1"); pct > 50 {
		t.Fatalf("t1 projected %.1f%%, above its promote ceiling", pct)
	}
}

func TestPromoteCeilingHighRestoresOldBehaviour(t *testing.T) {
	e := newEnv(t)
	e.smallTier("t1", 1, 45).PromoteCeilingPct = 90
	e.smallTier("t2", 2, 10)
	e.file("t2", "big", 30*kib, 30) // 45% -> 75%, under high
	e.heat("big", 4)
	wantMoves(t, e.plan(), "promote big t2->t1")
}

func TestDemoteThenPromoteEndsAtLow(t *testing.T) {
	e := newEnv(t)
	e.smallTier("t1", 1, 93)
	e.smallTier("t2", 2, 10)
	for i := range 10 {
		e.file("t1", fmt.Sprintf("cold%d", i), 5*kib, 400) // 50 KiB of cold files
	}
	e.file("t2", "hot1", 3*kib, 30)
	e.file("t2", "hot2", 3*kib, 30)
	e.heat("hot1", 4)
	e.heat("hot2", 4)
	for _, whole := range []bool{false, true} {
		e.opts.WholeBacklog = whole
		p := e.plan()
		var demoted, promoted int
		for _, m := range p.Moves {
			switch m.Kind {
			case planner.ActionDemote:
				demoted++
			case planner.ActionPromote:
				promoted++
			}
		}
		// 93% -> demote 9 files (45 KiB) to 48% -> only one 3 KiB promotion would fit under 50%, and it does not.
		if demoted != 9 || promoted != 0 {
			t.Fatalf("whole=%v: %d demotions, %d promotions, t1 at %.1f%%", whole, demoted, promoted, projectedPct(t, p, "t1"))
		}
		if pct := projectedPct(t, p, "t1"); pct > 50 {
			t.Fatalf("whole=%v: t1 projected %.1f%%, want <= low watermark 50", whole, pct)
		}
	}
}

func TestDemotionsStillFillToHigh(t *testing.T) {
	e := newEnv(t)
	e.smallTier("t1", 1, 95)
	e.smallTier("t2", 2, 60) // above its low watermark, below high
	e.cfg.Rules = nil
	for i := range 5 {
		e.file("t1", fmt.Sprintf("cold%d", i), 5*kib, 400)
	}
	p := e.plan()
	// t2 is above its low watermark but a demotion may still fill it up to its high watermark: 60% -> 85%.
	wantMoves(t, p, "demote cold0 t1->t2", "demote cold1 t1->t2", "demote cold2 t1->t2", "demote cold3 t1->t2", "demote cold4 t1->t2")
	if pct := projectedPct(t, p, "t2"); pct <= 50 || pct > 90 {
		t.Fatalf("t2 projected %.1f%%", pct)
	}
}

func TestUpwardMovesUseCeiling(t *testing.T) {
	e := newEnv(t)
	e.smallTier("t1", 1, 45)
	e.smallTier("t2", 2, 10)
	e.cfg.Rules = []config.PathRule{{Name: "fast", PathPrefixes: []string{"pinned/"}, MinTierRank: 0, MaxTierRank: 1}}
	e.file("t2", "pinned/a", 4*kib, 30) // 45% -> 49%
	e.file("t2", "pinned/b", 4*kib, 30) // would end at 53%
	p := e.plan()
	if len(p.Moves) != 1 || p.Moves[0].Kind != planner.ActionPolicyMove || p.Moves[0].DstTierID != "t1" {
		t.Fatalf("want one policy move into t1, got %+v", p.Moves)
	}
	if pct := projectedPct(t, p, "t1"); pct > 50 {
		t.Fatalf("t1 projected %.1f%%", pct)
	}
}

func TestProactiveDrainOffByDefault(t *testing.T) {
	e := newEnv(t)
	e.smallTier("t1", 1, 70)
	e.smallTier("t2", 2, 10)
	e.file("t1", "cold", 5*kib, 400)
	wantMoves(t, e.plan())
}

func TestProactiveDrainToLow(t *testing.T) {
	e := newEnv(t)
	e.cfg.Mover.ProactiveDrain = true
	e.smallTier("t1", 1, 62)
	e.smallTier("t2", 2, 10)
	for i := range 4 {
		e.file("t1", fmt.Sprintf("cold%d", i), 5*kib, 400+i) // cold3 is the coldest
	}
	p := e.plan()
	// 62% -> 57% -> 52% -> 47%: three files.
	wantMoves(t, p, "demote cold1 t1->t2", "demote cold2 t1->t2", "demote cold3 t1->t2")
	for _, m := range p.Moves {
		if !strings.HasPrefix(m.Reason, "proactive drain:") {
			t.Fatalf("reason %q", m.Reason)
		}
	}
	if pct := projectedPct(t, p, "t1"); pct > 50 {
		t.Fatalf("t1 projected %.1f%%", pct)
	}
}

func TestProactiveDrainRespectsDestLow(t *testing.T) {
	e := newEnv(t)
	e.cfg.Mover.ProactiveDrain = true
	e.smallTier("t1", 1, 60)
	e.smallTier("t2", 2, 47) // a 5 KiB drain would bring it to 52%, over its low watermark
	e.smallTier("t3", 3, 10)
	e.file("t1", "cold", 5*kib, 400)
	wantMoves(t, e.plan(), "demote cold t1->t3")

	e.cfg.Rules = []config.PathRule{{Name: "lan", PathPrefixes: []string{"cold"}, MinTierRank: 0, MaxTierRank: 2}}
	wantMoves(t, e.plan()) // t3 not allowed, t2 has no drain room
}

func TestProactiveDrainSkipsYoungAndHot(t *testing.T) {
	e := newEnv(t)
	e.cfg.Mover.ProactiveDrain = true
	e.smallTier("t1", 1, 60)
	e.smallTier("t2", 2, 10)
	e.file("t1", "young", 5*kib, 2) // min_demote_idle_days is 7
	e.file("t1", "hot", 5*kib, 400)
	e.heat("hot", 4) // >= promote_score_threshold 3
	wantMoves(t, e.plan())
}

func TestProactiveDrainLowestBudgetPriority(t *testing.T) {
	e := newEnv(t)
	e.cfg.Mover.ProactiveDrain = true
	e.cfg.Mover.MaxBytesPerRun = fmt.Sprintf("%dB", 4*kib)
	e.smallTier("t1", 1, 30)
	e.smallTier("t2", 2, 60)
	e.smallTier("t3", 3, 10)
	e.file("t2", "cold", 4*kib, 400)
	e.file("t3", "hot", 4*kib, 30)
	e.heat("hot", 4)
	wantMoves(t, e.plan(), "promote hot t3->t1")

	e.opts.WholeBacklog = true
	wantMoves(t, e.plan(), "promote hot t3->t1", "demote cold t2->t3")
}

func TestBuildPlanCancelled(t *testing.T) {
	t.Run("before planning", func(t *testing.T) {
		e := newEnv(t)
		e.tier("t0", 0, tight, "")
		e.tier("t1", 1, roomy, "")
		e.file("t0", "a.bin", 4096, 30)
		if err := e.cfg.NormalizeAndValidate(); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		opts := planner.Options{InspectMount: func(mp, _ string) (btrfs.Usage, error) { return e.usage[mp], nil }}
		if p, err := planner.BuildPlanWithOptions(ctx, e.cfg, nil, opts); !errors.Is(err, context.Canceled) || p != nil {
			t.Fatalf("plan=%v err=%v", p, err)
		}
	})

	t.Run("while scanning", func(t *testing.T) {
		e := newEnv(t)
		e.tier("t0", 0, tight, "")
		e.tier("t1", 1, roomy, "")
		e.file("t0", "a.bin", 4096, 30)
		if err := e.cfg.NormalizeAndValidate(); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		// Each tier is inspected right before it is scanned: a SIGTERM arriving now must stop the plan.
		opts := planner.Options{InspectMount: func(mp, _ string) (btrfs.Usage, error) {
			cancel()
			return e.usage[mp], nil
		}}
		if p, err := planner.BuildPlanWithOptions(ctx, e.cfg, nil, opts); !errors.Is(err, context.Canceled) || p != nil {
			t.Fatalf("plan=%v err=%v", p, err)
		}
	})
}

// touch sets a file's atime and mtime to the given ages in days.
func touch(t *testing.T, p string, atimeDays, mtimeDays int) {
	t.Helper()
	ago := func(d int) time.Time { return time.Now().Add(-time.Duration(d) * 24 * time.Hour) }
	if err := os.Chtimes(p, ago(atimeDays), ago(mtimeDays)); err != nil {
		t.Fatal(err)
	}
}

// readAt records reads of rel in the heat store as if heatd saw them daysAgo.
func (e *env) readAt(rel string, count int64, daysAgo int) {
	e.openStore()
	ts := time.Now().Add(-time.Duration(daysAgo) * 24 * time.Hour).Unix()
	if err := e.st.RecordReadBatch([]store.ReadEvent{
		{TierID: "x", RelPath: rel, RelDir: filepath.Dir(rel), Count: count},
	}, ts, 168); err != nil {
		e.t.Fatal(err)
	}
}

func TestIdleSourceAtimeCountsAnyRead(t *testing.T) {
	e := newEnv(t)
	e.cfg.Mover.ProactiveDrain = true
	e.smallTier("t1", 1, 60)
	e.smallTier("t2", 2, 10)
	touch(t, e.file("t1", "scanned", 5*kib, 0), 1, 400) // read by a scanner yesterday, unchanged for 400 days
	wantMoves(t, e.plan())
}

func TestIdleSourceHeatIgnoresAtime(t *testing.T) {
	e := newEnv(t)
	e.cfg.Mover.ProactiveDrain = true
	e.cfg.Mover.IdleSource = "heat"
	e.smallTier("t1", 1, 60)
	e.smallTier("t2", 2, 10)
	touch(t, e.file("t1", "scanned", 5*kib, 0), 1, 400)
	touch(t, e.file("t1", "edited", 5*kib, 0), 400, 2) // mtime still counts: changed 2 days ago
	wantMoves(t, e.plan(), "demote scanned t1->t2")
}

func TestIdleSourceHeatCountsRecordedReads(t *testing.T) {
	e := newEnv(t)
	e.cfg.Mover.ProactiveDrain = true
	e.cfg.Mover.IdleSource = "heat"
	e.smallTier("t1", 1, 70)
	e.smallTier("t2", 2, 10)
	e.file("t1", "read-recently", 5*kib, 400)
	e.readAt("read-recently", 1, 2) // a real read 2 days ago: below min_demote_idle_days 7, heat below threshold
	e.file("t1", "read-long-ago", 5*kib, 400)
	e.readAt("read-long-ago", 1, 60) // decayed far below the heat snapshot's score cut-off, still counts as read
	e.file("t1", "never-read", 5*kib, 400)
	wantMoves(t, e.plan(), "demote never-read t1->t2", "demote read-long-ago t1->t2")
}

func TestIdleSourceHeatHardlinkReadByAnyName(t *testing.T) {
	e := newEnv(t)
	e.cfg.Mover.ProactiveDrain = true
	e.cfg.Mover.IdleSource = "heat"
	e.smallTier("t1", 1, 60)
	e.smallTier("t2", 2, 10)
	p := e.file("t1", "a/name1", 5*kib, 400)
	if err := os.MkdirAll(filepath.Join(filepath.Dir(p), "..", "b"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(p, filepath.Join(filepath.Dir(p), "..", "b", "name2")); err != nil {
		t.Fatal(err)
	}
	wantMoves(t, e.plan(), "demote a/name1 t1->t2")
	e.readAt("b/name2", 1, 1) // read yesterday through the other name
	wantMoves(t, e.plan())
}
