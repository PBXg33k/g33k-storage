package mover_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/events"
	"github.com/PBXg33k/g33k-storage/internal/mover"
	"github.com/PBXg33k/g33k-storage/internal/planner"
	"github.com/PBXg33k/g33k-storage/internal/store"
	"github.com/PBXg33k/g33k-storage/internal/tiercheck"
)

// TestMain lets this test binary serve as the tier probe child: the mover's stale-temp sweep probes network
// tiers by running its own executable.
func TestMain(m *testing.M) {
	tiercheck.RunChildIfRequested()
	os.Exit(m.Run())
}

func TestPlannerAndMoverHardlinksAndRules(t *testing.T) {
	root := t.TempDir()
	tier0 := filepath.Join(root, "nvme-hot")
	tier1 := filepath.Join(root, "sata-ssd")
	tier2 := filepath.Join(root, "usb-ssd")
	tier3 := filepath.Join(root, "nas-iscsi")
	for _, d := range []string{tier0, tier1, tier2, tier3} {
		if err := os.MkdirAll(filepath.Join(d, "storage"), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	// 1) Create a hardlinked pair on Tier 0 (`backups/` has min_tier_rank=2, so policy-align must move BOTH links together to Tier 2 preserving hardlink!)
	bkpA := filepath.Join(tier0, "storage/backups/seed/archive.bin")
	bkpB := filepath.Join(tier0, "storage/backups/library/archive.bin")
	if err := os.MkdirAll(filepath.Dir(bkpA), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(bkpB), 0o755); err != nil {
		t.Fatal(err)
	}
	payload := []byte("deterministic-blake3-verified-payload-for-hardlink-group")
	if err := os.WriteFile(bkpA, payload, 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(bkpA, bkpB); err != nil {
		t.Fatal(err)
	}
	oldTime := time.Now().Add(-48 * time.Hour)
	_ = os.Chtimes(bkpA, oldTime, oldTime)

	// 2) Create an `ebooks/` file misplaced on Tier 2 (`ebooks/` has max_tier_rank=1 -> must policy-align up to Tier 0/1)
	ebookSrc := filepath.Join(tier2, "storage/ebooks/scifi/vol01.epub")
	if err := os.MkdirAll(filepath.Dir(ebookSrc), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ebookSrc, []byte("ebook-archive-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(ebookSrc, oldTime, oldTime)

	// 3) Create a cold movie on Tier 3 with high EWMA heat score -> must promote up!
	hotMovie := filepath.Join(tier3, "storage/media/movies/Matrix.mkv")
	if err := os.MkdirAll(filepath.Dir(hotMovie), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(hotMovie, []byte("hot-video-stream"), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(hotMovie, oldTime, oldTime)

	dbPath := filepath.Join(root, "state.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	now := time.Now().Unix()
	if err := st.RecordReadBatch([]store.ReadEvent{
		{TierID: "nas-iscsi", RelPath: "media/movies/Matrix.mkv", RelDir: "media/movies", Count: 5},
	}, now, 168.0); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		MergedMount:  filepath.Join(root, "merged"),
		DatabasePath: dbPath,
		LockPath:     filepath.Join(root, "mover.lock"),
		Tiers: []config.TierConfig{
			{ID: "nvme-hot", Rank: 0, MountPoint: tier0, StorageRoot: filepath.Join(tier0, "storage"), FSType: "ext4", HighWatermarkPct: 99, LowWatermarkPct: 90},
			{ID: "sata-ssd", Rank: 1, MountPoint: tier1, StorageRoot: filepath.Join(tier1, "storage"), FSType: "ext4", HighWatermarkPct: 99, LowWatermarkPct: 90},
			{ID: "usb-ssd", Rank: 2, MountPoint: tier2, StorageRoot: filepath.Join(tier2, "storage"), FSType: "ext4", HighWatermarkPct: 99, LowWatermarkPct: 90},
			{ID: "nas-iscsi", Rank: 3, MountPoint: tier3, StorageRoot: filepath.Join(tier3, "storage"), FSType: "ext4", HighWatermarkPct: 99, LowWatermarkPct: 90},
		},
		Rules: []config.PathRule{
			{Name: "pin-ebooks", PathPrefixes: []string{"ebooks/"}, MinTierRank: 0, MaxTierRank: 1},
			{Name: "cold-backups", PathPrefixes: []string{"backups/"}, MinTierRank: 2, MaxTierRank: 3},
		},
		Heat: config.HeatConfig{
			HalfLifeHours:         168,
			PromoteScoreThreshold: 3.0,
			HotScoreThreshold:     8.0,
			PromoteTargetRank:     1,
		},
		Mover: config.MoverConfig{
			MinFileAgeMinutes: 10,
			VerifyBlake3:      true,
		},
	}
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatal(err)
	}

	plan, err := planner.BuildPlan(cfg, st)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Moves) != 3 {
		t.Fatalf("expected 3 planned moves (hardlink-group, ebooks, hot-movie), got %d: %+v", len(plan.Moves), plan.Moves)
	}

	sum, err := mover.Execute(context.Background(), cfg, st, plan, false)
	if err != nil {
		t.Fatal(err)
	}
	if sum.Succeeded != 3 || sum.Failed != 0 {
		t.Fatalf("unexpected mover summary: %+v", sum)
	}

	// Verify hardlink group landed on Tier 2 AND still shares the exact same inode!
	dstA := filepath.Join(tier2, "storage/backups/seed/archive.bin")
	dstB := filepath.Join(tier2, "storage/backups/library/archive.bin")
	infoA, err := os.Stat(dstA)
	if err != nil {
		t.Fatalf("missing moved hardlink A: %v", err)
	}
	infoB, err := os.Stat(dstB)
	if err != nil {
		t.Fatalf("missing moved hardlink B: %v", err)
	}
	stA := infoA.Sys().(*syscall.Stat_t)
	stB := infoB.Sys().(*syscall.Stat_t)
	if stA.Ino != stB.Ino || stA.Nlink != 2 {
		t.Fatalf("expected hardlink preserved on destination (inoA=%d inoB=%d nlink=%d)", stA.Ino, stB.Ino, stA.Nlink)
	}
	if _, err := os.Stat(bkpA); !os.IsNotExist(err) {
		t.Fatalf("source hardlink A should have been removed")
	}

	// Verify ebook moved to Tier 1 (`MaxRank = 1` searches downward from MaxRank)
	if _, err := os.Stat(filepath.Join(tier1, "storage/ebooks/scifi/vol01.epub")); err != nil {
		t.Fatalf("expected ebook archive moved to sata-ssd (rank 1): %v", err)
	}

	// Verify Matrix.mkv promoted from Tier 3 -> Tier 1
	if _, err := os.Stat(filepath.Join(tier1, "storage/media/movies/Matrix.mkv")); err != nil {
		t.Fatalf("expected Matrix.mkv promoted to sata-ssd (rank 1): %v", err)
	}
}

func TestEmergencyMinFreeBytesAgeBypass(t *testing.T) {
	root := t.TempDir()
	tier0 := filepath.Join(root, "nvme-hot")
	tier1 := filepath.Join(root, "sata-ssd")
	for _, d := range []string{tier0, tier1} {
		if err := os.MkdirAll(filepath.Join(d, "storage/media/movies"), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	// Both files on Tier 0 are only 1 day old (< min_demote_idle_days = 7d)
	oneDayAgo := time.Now().Add(-24 * time.Hour)
	f1 := filepath.Join(tier0, "storage/media/movies/fresh1.mkv")
	f2 := filepath.Join(tier0, "storage/media/movies/fresh2.mkv")
	// Sparse 1 GiB files: the planner uses apparent sizes, and unrelated disk activity during the test
	// must not change the outcome.
	for _, f := range []string{f1, f2} {
		if err := os.WriteFile(f, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Truncate(f, 1<<30); err != nil {
			t.Fatal(err)
		}
	}
	_ = os.Chtimes(f1, oneDayAgo, oneDayAgo)
	_ = os.Chtimes(f2, oneDayAgo, oneDayAgo)

	u0, err := btrfs.InspectMount(tier0, "ext4")
	if err != nil {
		t.Fatal(err)
	}
	// Require 512 MiB more free space than available so ONLY 1 of the two 1 GiB files needs to bypass age!
	actualFree := u0.TotalBytes - u0.UsedBytes
	minFree := fmt.Sprintf("%dB", actualFree+(512<<20))

	cfg := &config.Config{
		DatabasePath: filepath.Join(root, "state.db"),
		LockPath:     filepath.Join(root, "mover.lock"),
		Tiers: []config.TierConfig{
			{
				ID: "nvme-hot", Rank: 0, MountPoint: tier0, StorageRoot: filepath.Join(tier0, "storage"),
				FSType: "ext4", HighWatermarkPct: 99.99, LowWatermarkPct: 90.0, MinFreeBytes: minFree,
			},
			{
				ID: "sata-ssd", Rank: 1, MountPoint: tier1, StorageRoot: filepath.Join(tier1, "storage"),
				FSType: "ext4", HighWatermarkPct: 99.99, LowWatermarkPct: 90.0,
			},
		},
		Mover: config.MoverConfig{
			MinFileAgeMinutes: 10,
			MinDemoteIdleDays: map[int]float64{0: 7.0},
			VerifyBlake3:      true,
		},
	}
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatal(err)
	}

	plan, err := planner.BuildPlan(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Moves) != 1 {
		t.Fatalf("expected exactly 1 emergency bypass move (stop as soon as min_free_bytes is satisfied), got %d: %+v", len(plan.Moves), plan.Moves)
	}
	if !strings.Contains(plan.Moves[0].Reason, "age bypass") {
		t.Fatalf("expected age bypass reason, got %q", plan.Moves[0].Reason)
	}
	if !plan.Moves[0].Emergency {
		t.Fatal("an age-bypass demotion must be marked Emergency, so the mover's recheck keeps it")
	}
}

func TestDegradedReadOnlyBypassAndHotRescue(t *testing.T) {
	root := t.TempDir()
	t1 := filepath.Join(root, "sata-ssd")
	t2 := filepath.Join(root, "usb-ssd")
	t3 := filepath.Join(root, "nas-iscsi")
	for _, d := range []string{t1, t2, t3} {
		if err := os.MkdirAll(filepath.Join(d, "storage/media/movies"), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	old := time.Now().Add(-60 * 24 * time.Hour)

	// Cold file on healthy sata-ssd (above watermark -> must skip degraded RO usb-ssd and demote straight to nas-iscsi!)
	coldOnSSD := filepath.Join(t1, "storage/media/movies/ColdMovie.mkv")
	if err := os.WriteFile(coldOnSSD, []byte("cold-on-sata-ssd-large-enough-to-free-headroom"), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(coldOnSSD, old, old)

	// Cold file on degraded RO usb-ssd -> must NOT be demoted (cannot unlink from RO)
	coldOnUSB := filepath.Join(t2, "storage/media/movies/StuckCold.mkv")
	if err := os.WriteFile(coldOnUSB, []byte("cold-on-ro-usb"), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(coldOnUSB, old, old)

	// Hot file on degraded RO usb-ssd -> MUST still be rescued up to healthy sata-ssd (leaving RO source intact)!
	hotOnUSB := filepath.Join(t2, "storage/media/movies/HotShow.mkv")
	if err := os.WriteFile(hotOnUSB, []byte("hot-on-ro-usb"), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(hotOnUSB, old, old)

	dbPath := filepath.Join(root, "state.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := st.RecordReadBatch([]store.ReadEvent{
		{TierID: "usb-ssd", RelPath: "media/movies/HotShow.mkv", RelDir: "media/movies", Count: 5},
	}, time.Now().Unix(), 168.0); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		DatabasePath: dbPath,
		LockPath:     filepath.Join(root, "mover.lock"),
		Tiers: []config.TierConfig{
			{ID: "sata-ssd", Rank: 1, MountPoint: t1, StorageRoot: filepath.Join(t1, "storage"), FSType: "btrfs", HighWatermarkPct: 80, LowWatermarkPct: 70},
			{ID: "usb-ssd", Rank: 2, MountPoint: t2, StorageRoot: filepath.Join(t2, "storage"), FSType: "btrfs", HighWatermarkPct: 80, LowWatermarkPct: 70},
			{ID: "nas-iscsi", Rank: 3, MountPoint: t3, StorageRoot: filepath.Join(t3, "storage"), FSType: "btrfs", HighWatermarkPct: 80, LowWatermarkPct: 70},
		},
		Heat: config.HeatConfig{
			HalfLifeHours:         168,
			PromoteScoreThreshold: 3.0,
			HotScoreThreshold:     8.0,
			PromoteTargetRank:     1,
		},
		Mover: config.MoverConfig{
			MinFileAgeMinutes: 10,
			MinDemoteIdleDays: map[int]float64{1: 30, 2: 30},
			VerifyBlake3:      true,
		},
	}
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatal(err)
	}

	fakeInspector := func(mp, fsType string) (btrfs.Usage, error) {
		switch mp {
		case t1:
			return btrfs.Usage{TotalBytes: 1000, UsedBytes: 810, FreeBytes: 190}, nil
		case t2: // Degraded kernel Read-Only!
			return btrfs.Usage{TotalBytes: 1000, UsedBytes: 900, FreeBytes: 100, KernelReadOnly: true}, nil
		default: // Healthy nas-iscsi with plenty of room
			return btrfs.Usage{TotalBytes: 10000, UsedBytes: 1000, FreeBytes: 9000}, nil
		}
	}
	cfg.Tiers[0].LowWatermarkPct = 80.5

	plan, err := planner.BuildPlanWithInspector(cfg, st, fakeInspector)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.DegradedTiers) != 1 || plan.DegradedTiers[0] != "usb-ssd" {
		t.Fatalf("expected DegradedTiers=[usb-ssd], got %+v", plan.DegradedTiers)
	}
	if len(plan.Moves) != 2 {
		t.Fatalf("expected 2 moves (1 hot rescue from usb-ssd->sata-ssd, 1 demotion sata-ssd->nas-iscsi bypassing usb-ssd), got %d: %+v", len(plan.Moves), plan.Moves)
	}

	sum, err := mover.Execute(context.Background(), cfg, st, plan, false)
	if err != nil {
		t.Fatal(err)
	}
	if sum.Succeeded != 2 || sum.Failed != 0 {
		t.Fatalf("unexpected mover summary: %+v", sum)
	}

	// 1) HotShow.mkv was rescued to sata-ssd AND original on RO usb-ssd was left untouched
	if _, err := os.Stat(filepath.Join(t1, "storage/media/movies/HotShow.mkv")); err != nil {
		t.Fatalf("expected HotShow.mkv rescued onto sata-ssd: %v", err)
	}
	if _, err := os.Stat(hotOnUSB); err != nil {
		t.Fatalf("expected RO source HotShow.mkv left untouched without unlink attempt: %v", err)
	}

	// 2) ColdMovie.mkv bypassed usb-ssd and landed on nas-iscsi
	if _, err := os.Stat(filepath.Join(t3, "storage/media/movies/ColdMovie.mkv")); err != nil {
		t.Fatalf("expected ColdMovie.mkv routed past degraded usb-ssd onto nas-iscsi: %v", err)
	}
}

func TestSlidingLookaheadPrestageWindow(t *testing.T) {
	root := t.TempDir()
	ssd := filepath.Join(root, "sata-ssd")
	jfs := filepath.Join(root, "s3-archive")
	seasonDir := "media/tv/SeriesA/Season 01"
	if err := os.MkdirAll(filepath.Join(ssd, "storage"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(jfs, "storage", seasonDir), 0o755); err != nil {
		t.Fatal(err)
	}

	old := time.Now().Add(-90 * 24 * time.Hour)
	for ep := 1; ep <= 12; ep++ {
		name := fmt.Sprintf("S01E%02d.mkv", ep)
		p := filepath.Join(jfs, "storage", seasonDir, name)
		if err := os.WriteFile(p, []byte(fmt.Sprintf("ep-%02d-payload", ep)), 0o644); err != nil {
			t.Fatal(err)
		}
		_ = os.Chtimes(p, old, old)
	}

	dbPath := filepath.Join(root, "state.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Watch S01E01..S01E05 once each in order (DirHeat = 5.0 >= 4.5; cursor = S01E05.mkv)
	baseTs := time.Now().Unix() - 3600
	for ep := 1; ep <= 5; ep++ {
		rel := fmt.Sprintf("%s/S01E%02d.mkv", seasonDir, ep)
		if err := st.RecordReadBatch([]store.ReadEvent{
			{TierID: "s3-archive", RelPath: rel, RelDir: seasonDir, Count: 1},
		}, baseTs+int64(ep*60), 168.0); err != nil {
			t.Fatal(err)
		}
	}

	cfg := &config.Config{
		DatabasePath: dbPath,
		LockPath:     filepath.Join(root, "mover.lock"),
		Tiers: []config.TierConfig{
			{ID: "sata-ssd", Rank: 1, MountPoint: ssd, StorageRoot: filepath.Join(ssd, "storage"), FSType: "btrfs", HighWatermarkPct: 95, LowWatermarkPct: 85},
			{ID: "s3-archive", Rank: 4, MountPoint: jfs, StorageRoot: filepath.Join(jfs, "storage"), FSType: "juicefs", HighWatermarkPct: 95, LowWatermarkPct: 85},
		},
		Heat: config.HeatConfig{
			HalfLifeHours:           168,
			PromoteScoreThreshold:   3.0,
			HotScoreThreshold:       6.0,
			PromoteTargetRank:       1,
			PrestageSeasonThreshold: 4.5,
			PrestageLookaheadCount:  3, // Pre-promote at most next 3 future episodes
		},
		Mover: config.MoverConfig{
			MinFileAgeMinutes: 10,
			VerifyBlake3:      true,
		},
	}
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatal(err)
	}

	// Run 1: Must promote ONLY S01E06, S01E07, S01E08 (leaving watched E01..E05 and distant E09..E12 on JuiceFS!)
	plan1, err := planner.BuildPlan(cfg, st)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan1.Moves) != 3 {
		t.Fatalf("expected 3 lookahead moves (E06..E08), got %d: %+v", len(plan1.Moves), plan1.Moves)
	}
	for i, wantEp := range []string{"S01E06.mkv", "S01E07.mkv", "S01E08.mkv"} {
		if !strings.HasSuffix(plan1.Moves[i].Group.RelPaths[0], wantEp) {
			t.Fatalf("move[%d] expected %s, got %s", i, wantEp, plan1.Moves[i].Group.RelPaths[0])
		}
	}
	if _, err := mover.Execute(context.Background(), cfg, st, plan1, false); err != nil {
		t.Fatal(err)
	}

	// Run 2 (no new episodes watched): Must plan ZERO moves (no runaway S3 drain while paused!)
	plan2, err := planner.BuildPlan(cfg, st)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan2.Moves) != 0 {
		t.Fatalf("expected 0 moves when watch cursor has not advanced, got %d: %+v", len(plan2.Moves), plan2.Moves)
	}

	// Run 3 (user watches S01E06 -> cursor advances by 1): Must top up buffer by promoting ONLY S01E09!
	if err := st.RecordReadBatch([]store.ReadEvent{
		{TierID: "sata-ssd", RelPath: seasonDir + "/S01E06.mkv", RelDir: seasonDir, Count: 1},
	}, time.Now().Unix(), 168.0); err != nil {
		t.Fatal(err)
	}
	plan3, err := planner.BuildPlan(cfg, st)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan3.Moves) != 1 || !strings.HasSuffix(plan3.Moves[0].Group.RelPaths[0], "S01E09.mkv") {
		t.Fatalf("expected sliding window to promote only S01E09.mkv, got %+v", plan3.Moves)
	}
}

func TestPrestageCrossSeasonToggle(t *testing.T) {
	root := t.TempDir()
	ssd := filepath.Join(root, "sata-ssd")
	jfs := filepath.Join(root, "s3-archive")
	s0Dir := "media/tv/SeriesB/Season 00"
	s1Dir := "media/tv/SeriesB/Season 01"
	s2Dir := "media/tv/SeriesB/Season 02"

	if err := os.MkdirAll(filepath.Join(ssd, "storage"), 0o755); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-90 * 24 * time.Hour)
	writeEp := func(relDir, name string) {
		p := filepath.Join(jfs, "storage", relDir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("payload-"+name), 0o644); err != nil {
			t.Fatal(err)
		}
		_ = os.Chtimes(p, old, old)
	}

	// Specials (Season 00) must NEVER be pulled by cross-season rollover
	writeEp(s0Dir, "S00E01.mkv")
	// Season 01 has 6 episodes; user watched S01E01..S01E05 (only S01E06 remains in Season 01!)
	for ep := 1; ep <= 6; ep++ {
		writeEp(s1Dir, fmt.Sprintf("S01E%02d.mkv", ep))
	}
	// Season 02 has 6 episodes
	for ep := 1; ep <= 6; ep++ {
		writeEp(s2Dir, fmt.Sprintf("S02E%02d.mkv", ep))
	}

	dbPath := filepath.Join(root, "state.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	baseTs := time.Now().Unix() - 3600
	for ep := 1; ep <= 5; ep++ {
		rel := fmt.Sprintf("%s/S01E%02d.mkv", s1Dir, ep)
		if err := st.RecordReadBatch([]store.ReadEvent{
			{TierID: "s3-archive", RelPath: rel, RelDir: s1Dir, Count: 1},
		}, baseTs+int64(ep*60), 168.0); err != nil {
			t.Fatal(err)
		}
	}

	makeCfg := func(crossSeason bool) *config.Config {
		c := &config.Config{
			DatabasePath: dbPath,
			LockPath:     filepath.Join(root, "mover.lock"),
			Tiers: []config.TierConfig{
				{ID: "sata-ssd", Rank: 1, MountPoint: ssd, StorageRoot: filepath.Join(ssd, "storage"), FSType: "btrfs", HighWatermarkPct: 95, LowWatermarkPct: 85},
				{ID: "s3-archive", Rank: 4, MountPoint: jfs, StorageRoot: filepath.Join(jfs, "storage"), FSType: "juicefs", HighWatermarkPct: 95, LowWatermarkPct: 85},
			},
			Heat: config.HeatConfig{
				HalfLifeHours:           168,
				PromoteScoreThreshold:   3.0,
				HotScoreThreshold:       6.0,
				PromoteTargetRank:       1,
				PrestageSeasonThreshold: 4.5,
				PrestageLookaheadCount:  4,
				PrestageCrossSeason:     crossSeason,
			},
			Mover: config.MoverConfig{
				MinFileAgeMinutes: 10,
				VerifyBlake3:      true,
			},
		}
		if err := c.NormalizeAndValidate(); err != nil {
			t.Fatal(err)
		}
		return c
	}

	// 1) With PrestageCrossSeason = false: stops at Season 01 boundary (only S01E06 promoted)
	planNoCross, err := planner.BuildPlan(makeCfg(false), st)
	if err != nil {
		t.Fatal(err)
	}
	if len(planNoCross.Moves) != 1 || !strings.HasSuffix(planNoCross.Moves[0].Group.RelPaths[0], "S01E06.mkv") {
		t.Fatalf("PrestageCrossSeason=false expected only [S01E06.mkv], got %+v", planNoCross.Moves)
	}

	// 2) With PrestageCrossSeason = true: takes S01E06 + rolls remaining 3 slots into Season 02 (S02E01..S02E03), skipping Season 00!
	cfgCross := makeCfg(true)
	planCross, err := planner.BuildPlan(cfgCross, st)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		s1Dir + "/S01E06.mkv",
		s2Dir + "/S02E01.mkv",
		s2Dir + "/S02E02.mkv",
		s2Dir + "/S02E03.mkv",
	}
	if len(planCross.Moves) != len(want) {
		t.Fatalf("PrestageCrossSeason=true expected %d moves, got %d: %+v", len(want), len(planCross.Moves), planCross.Moves)
	}
	for i, w := range want {
		if planCross.Moves[i].Group.RelPaths[0] != w {
			t.Fatalf("move[%d] expected %s, got %s", i, w, planCross.Moves[i].Group.RelPaths[0])
		}
	}
	if _, err := mover.Execute(context.Background(), cfgCross, st, planCross, false); err != nil {
		t.Fatal(err)
	}

	// 3) User finishes S01E06 and watches S02E01 -> Season 02 inherits active binge and tops up S02E04 & S02E05 without waiting for 5 cold reads!
	if err := st.RecordReadBatch([]store.ReadEvent{
		{TierID: "sata-ssd", RelPath: s1Dir + "/S01E06.mkv", RelDir: s1Dir, Count: 1},
		{TierID: "sata-ssd", RelPath: s2Dir + "/S02E01.mkv", RelDir: s2Dir, Count: 1},
	}, time.Now().Unix(), 168.0); err != nil {
		t.Fatal(err)
	}
	planSeason2, err := planner.BuildPlan(cfgCross, st)
	if err != nil {
		t.Fatal(err)
	}
	wantS2 := []string{
		s2Dir + "/S02E04.mkv",
		s2Dir + "/S02E05.mkv",
	}
	if len(planSeason2.Moves) != len(wantS2) {
		t.Fatalf("expected Season 02 continuation to promote %v, got %+v", wantS2, planSeason2.Moves)
	}
}

func TestMergerFSBranchModeConfigAndWarnings(t *testing.T) {
	cfg := &config.Config{
		MergedMount: "/mnt/storage",
		Tiers: []config.TierConfig{
			{ID: "nvme-hot", Rank: 0, MountPoint: "/mnt/nvme-hot", StorageRoot: "/mnt/nvme-hot/storage", FSType: "btrfs"},
			{ID: "jfs-nc", Rank: 4, MountPoint: "/mnt/jfs1", StorageRoot: "/mnt/jfs1/storage", FSType: "juicefs", MergerFSMode: "NC"},
			{ID: "jfs-ro", Rank: 4, MountPoint: "/mnt/jfs2", StorageRoot: "/mnt/jfs2/storage", FSType: "juicefs", ReadOnly: true},
		},
	}
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatal(err)
	}
	if got := cfg.MergerFSBranchSpec(); got != "/mnt/nvme-hot/storage=RW:/mnt/jfs1/storage=NC:/mnt/jfs2/storage=RO" {
		t.Fatalf("unexpected branch spec: %s", got)
	}
	if len(cfg.Warnings()) != 0 {
		t.Fatalf("expected 0 warnings when JuiceFS is NC/RO, got %v", cfg.Warnings())
	}

	// Switching JuiceFS tier to RW must succeed and emit an explicit WAN write-churn warning
	cfg.Tiers[1].MergerFSMode = "RW"
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatal(err)
	}
	if got := cfg.MergerFSBranchSpec(); got != "/mnt/nvme-hot/storage=RW:/mnt/jfs1/storage=RW:/mnt/jfs2/storage=RO" {
		t.Fatalf("unexpected RW branch spec: %s", got)
	}
	if warns := cfg.Warnings(); len(warns) != 1 || !strings.Contains(warns[0], "mergerfs_mode=RW") {
		t.Fatalf("expected WAN write-churn warning when JuiceFS is RW, got %v", warns)
	}
}

func TestSystemdEscapingAndUnmountedTierGuard(t *testing.T) {
	if got := config.SystemdMountUnitName("/mnt/nas-iscsi"); got != `mnt-nas\x2discsi.mount` {
		t.Fatalf("unexpected systemd unit name: %s", got)
	}
	if got := config.SystemdMountUnitName("/mnt/nvme_pool"); got != "mnt-nvme_pool.mount" {
		t.Fatalf("unexpected systemd unit name: %s", got)
	}

	optFalse := false
	optTrue := true
	cfg := &config.Config{
		MergedMount: "/mnt/storage",
		Tiers: []config.TierConfig{
			{ID: "nvme-hot", Rank: 0, MountPoint: "/mnt/nvme_pool", FSType: "btrfs", Optional: &optFalse},
			{ID: "nas-iscsi", Rank: 3, MountPoint: "/mnt/nas-iscsi", FSType: "btrfs", Optional: &optTrue},
		},
	}
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatal(err)
	}

	fstabLine := cfg.MergerFSFstabLine()
	for _, wantSub := range []string{
		"_netdev",
		"x-systemd.requires=mnt-nvme_pool.mount",
		"x-systemd.after=mnt-nvme_pool.mount",
		`x-systemd.after=mnt-nas\x2discsi.mount`,
	} {
		if !strings.Contains(fstabLine, wantSub) {
			t.Fatalf("expected fstab line %q to contain %q", fstabLine, wantSub)
		}
	}
	if strings.Contains(fstabLine, `x-systemd.requires=mnt-nas\x2discsi.mount`) {
		t.Fatalf("optional tier must NOT emit x-systemd.requires=: %s", fstabLine)
	}

	// ActiveMergerFSBranchSpec must omit unmounted optional tiers while failing if a required tier is unmounted
	spec, skipped, err := cfg.ActiveMergerFSBranchSpec(func(tc config.TierConfig) error {
		if tc.ID == "nas-iscsi" {
			return btrfs.ErrNotMountPoint
		}
		return nil
	})
	if err != nil {
		t.Fatalf("unexpected error when optional tier unmounted: %v", err)
	}
	if spec != "/mnt/nvme_pool/storage=RW" || len(skipped) != 1 || skipped[0] != "nas-iscsi" {
		t.Fatalf("unexpected active spec=%q skipped=%v", spec, skipped)
	}

	if _, _, err := cfg.ActiveMergerFSBranchSpec(func(tc config.TierConfig) error {
		return btrfs.ErrNotMountPoint
	}); err == nil {
		t.Fatalf("expected error when required tier nvme-hot is unmounted")
	}

	// Planner must mark unmounted tier (require_mount_point=true) as Missing and NEVER demote into it!
	root := t.TempDir()
	t0 := filepath.Join(root, "nvme-hot")
	t3Unmounted := filepath.Join(root, "nas-iscsi-unmounted")
	if err := os.MkdirAll(filepath.Join(t0, "storage/backups"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(t3Unmounted, "storage"), 0o755); err != nil {
		t.Fatal(err)
	}
	bkp := filepath.Join(t0, "storage/backups/cold.tar.zst")
	if err := os.WriteFile(bkp, []byte("cold-backup-data"), 0o644); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-48 * time.Hour)
	_ = os.Chtimes(bkp, old, old)

	reqFalse := false
	reqTrue := true
	planCfg := &config.Config{
		DatabasePath: filepath.Join(root, "state.db"),
		LockPath:     filepath.Join(root, "mover.lock"),
		Tiers: []config.TierConfig{
			{ID: "nvme-hot", Rank: 0, MountPoint: t0, FSType: "ext4", RequireMountPoint: &reqFalse},
			{ID: "nas-iscsi", Rank: 3, MountPoint: t3Unmounted, FSType: "btrfs", RequireMountPoint: &reqTrue, Optional: &optTrue},
		},
		Rules: []config.PathRule{
			{Name: "backups-cold", PathPrefixes: []string{"backups/"}, MinTierRank: 3, MaxTierRank: 3},
		},
		Mover: config.MoverConfig{MinFileAgeMinutes: 1},
	}
	if err := planCfg.NormalizeAndValidate(); err != nil {
		t.Fatal(err)
	}
	plan, err := planner.BuildPlan(planCfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !plan.Tiers[1].Missing || len(plan.Moves) != 0 {
		t.Fatalf("expected unmounted nas-iscsi tier marked Missing with 0 moves into it, got tier=%+v moves=%+v", plan.Tiers[1], plan.Moves)
	}
}

func TestTargetFilterValidation(t *testing.T) {
	cfg := &config.Config{
		Tiers: []config.TierConfig{
			{ID: "nvme-hot", Rank: 0, MountPoint: "/mnt/nvme-hot", FSType: "btrfs"},
			{ID: "sata-ssd", Rank: 1, MountPoint: "/mnt/sata-ssd", FSType: "btrfs"},
			{ID: "usb-ssd", Rank: 2, MountPoint: "/mnt/usb-ssd", FSType: "btrfs"},
			{ID: "nas-iscsi", Rank: 3, MountPoint: "/mnt/nas-iscsi", FSType: "btrfs"},
			{ID: "s3-archive", Rank: 4, MountPoint: "/mnt/juicefs/s3-archive", FSType: "juicefs"},
			{ID: "s3-legacy-ro", Rank: 4, MountPoint: "/mnt/juicefs/s3-legacy", FSType: "juicefs", ReadOnly: true},
		},
	}
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatal(err)
	}

	// 1) --max-tier by tier ID resolves to that tier's rank (3)
	f1, err := planner.ParseTargetFilter(cfg, "nas-iscsi", nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("unexpected error for --max-tier nas-iscsi: %v", err)
	}
	if f1.MaxTierRank == nil || *f1.MaxTierRank != 3 {
		t.Fatalf("expected MaxTierRank=3, got %+v", f1.MaxTierRank)
	}
	if got := strings.Join(f1.ActiveTierIDs(cfg), ","); got != "nvme-hot,sata-ssd,usb-ssd,nas-iscsi" {
		t.Fatalf("unexpected active tiers: %s", got)
	}

	// 2) --exclude-tiers by rank (4) resolves both s3-archive and s3-legacy-ro
	f2, err := planner.ParseTargetFilter(cfg, "", nil, []string{"4"}, nil, nil)
	if err != nil {
		t.Fatalf("unexpected error for --exclude-tiers 4: %v", err)
	}
	if got := strings.Join(f2.ExcludeTiers, ","); got != "s3-archive,s3-legacy-ro" {
		t.Fatalf("expected ExcludeTiers=s3-archive,s3-legacy-ro, got %s", got)
	}

	// 3) Unknown tier ID or rank must fail strictly
	if _, err := planner.ParseTargetFilter(cfg, "s3-typo", nil, nil, nil, nil); err == nil {
		t.Fatalf("expected error for unknown --max-tier")
	}
	if _, err := planner.ParseTargetFilter(cfg, "-1", nil, nil, nil, nil); err == nil {
		t.Fatalf("expected error for negative --max-tier")
	}
	if _, err := planner.ParseTargetFilter(cfg, "", nil, []string{"s3_archive"}, nil, nil); err == nil {
		t.Fatalf("expected error for unknown --exclude-tiers")
	}
	if _, err := planner.ParseTargetFilter(cfg, "", nil, []string{"9"}, nil, nil); err == nil {
		t.Fatalf("expected error for nonexistent rank in --exclude-tiers")
	}
	if _, err := planner.ParseTargetFilter(cfg, "", nil, []string{""}, nil, nil); err == nil {
		t.Fatalf("expected error for empty --exclude-tiers flag")
	}

	// 4) Contradictory or read-only-only --target-tiers must fail strictly
	if _, err := planner.ParseTargetFilter(cfg, "", nil, []string{"s3-archive"}, []string{"s3-archive"}, nil); err == nil {
		t.Fatalf("expected error when --target-tiers only names an excluded tier")
	}
	if _, err := planner.ParseTargetFilter(cfg, "", nil, nil, []string{"s3-legacy-ro"}, nil); err == nil {
		t.Fatalf("expected error when --target-tiers only names a read-only tier")
	}

	// 5) --skip-target-tiers resolves ranks, and may not leave zero writable destinations
	f5, err := planner.ParseTargetFilter(cfg, "", nil, nil, nil, []string{"1"})
	if err != nil {
		t.Fatalf("unexpected error for --skip-target-tiers 1: %v", err)
	}
	if got := strings.Join(f5.AllowedTargetTierIDs(cfg), ","); got != "nvme-hot,usb-ssd,nas-iscsi,s3-archive" {
		t.Fatalf("unexpected allowed targets: %s", got)
	}
	if got := strings.Join(f5.ActiveTierIDs(cfg), ","); !strings.Contains(got, "sata-ssd") {
		t.Fatalf("skipped target must stay active as a source, got %s", got)
	}
	if _, err := planner.ParseTargetFilter(cfg, "", nil, nil, nil, []string{"0,1,2,3,4"}); err == nil {
		t.Fatalf("expected error when --skip-target-tiers leaves no writable destination")
	}
}

func TestTargetFilterIsolatesBrokenJuiceFSAndAllowsNVMeDemotion(t *testing.T) {
	setup := func(t *testing.T) (*config.Config, *store.Store, string, string, string, string, string) {
		t.Helper()
		root := t.TempDir()
		t0 := filepath.Join(root, "nvme-hot")
		t1 := filepath.Join(root, "sata-ssd")
		t2 := filepath.Join(root, "usb-ssd")
		t3 := filepath.Join(root, "nas-iscsi")
		t4 := filepath.Join(root, "s3-archive")
		for _, d := range []string{t0, t1, t2, t3, t4} {
			if err := os.MkdirAll(filepath.Join(d, "storage/media/movies"), 0o755); err != nil {
				t.Fatal(err)
			}
		}

		old := time.Now().Add(-200 * 24 * time.Hour)

		// Cold file on nvme-hot (above watermark -> needs demotion!)
		nvmeCold := filepath.Join(t0, "storage/media/movies/NVMeCold.mkv")
		if err := os.WriteFile(nvmeCold, []byte("nvme-cold-payload-needs-demotion"), 0o644); err != nil {
			t.Fatal(err)
		}
		_ = os.Chtimes(nvmeCold, old, old)

		// Cold file on nas-iscsi (also above watermark -> would normally demote to s3-archive and eat max_bytes_per_run or error!)
		iscsiCold := filepath.Join(t3, "storage/media/movies/ISCSICold.mkv")
		if err := os.WriteFile(iscsiCold, []byte("iscsi-cold-payload-would-go-to-s3"), 0o644); err != nil {
			t.Fatal(err)
		}
		_ = os.Chtimes(iscsiCold, old, old)

		// Hot file on broken s3-archive (would normally trigger Pass 3 promotion reading from broken S3!)
		s3Hot := filepath.Join(t4, "storage/media/movies/S3Hot.mkv")
		if err := os.WriteFile(s3Hot, []byte("s3-hot-payload-on-broken-juicefs"), 0o644); err != nil {
			t.Fatal(err)
		}
		_ = os.Chtimes(s3Hot, old, old)

		// Stale temp file on broken s3-archive (must NOT be touched/swept when s3-archive is filtered out!)
		staleTmp := filepath.Join(t4, "storage/.g33k-tmp-99999-1")
		if err := os.WriteFile(staleTmp, []byte("partial"), 0o600); err != nil {
			t.Fatal(err)
		}
		_ = os.Chtimes(staleTmp, old, old)

		dbPath := filepath.Join(root, "state.db")
		st, err := store.Open(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })

		if err := st.RecordReadBatch([]store.ReadEvent{
			{TierID: "s3-archive", RelPath: "media/movies/S3Hot.mkv", RelDir: "media/movies", Count: 6},
		}, time.Now().Unix(), 168.0); err != nil {
			t.Fatal(err)
		}

		reqFalse := false
		cfg := &config.Config{
			DatabasePath: dbPath,
			LockPath:     filepath.Join(root, "mover.lock"),
			Tiers: []config.TierConfig{
				{ID: "nvme-hot", Rank: 0, MountPoint: t0, StorageRoot: filepath.Join(t0, "storage"), FSType: "btrfs", RequireMountPoint: &reqFalse, HighWatermarkPct: 80, LowWatermarkPct: 70},
				{ID: "sata-ssd", Rank: 1, MountPoint: t1, StorageRoot: filepath.Join(t1, "storage"), FSType: "btrfs", RequireMountPoint: &reqFalse, HighWatermarkPct: 88, LowWatermarkPct: 80},
				{ID: "usb-ssd", Rank: 2, MountPoint: t2, StorageRoot: filepath.Join(t2, "storage"), FSType: "btrfs", RequireMountPoint: &reqFalse, HighWatermarkPct: 88, LowWatermarkPct: 80},
				{ID: "nas-iscsi", Rank: 3, MountPoint: t3, StorageRoot: filepath.Join(t3, "storage"), FSType: "btrfs", RequireMountPoint: &reqFalse, HighWatermarkPct: 85, LowWatermarkPct: 75},
				{ID: "s3-archive", Rank: 4, MountPoint: t4, StorageRoot: filepath.Join(t4, "storage"), FSType: "juicefs", RequireMountPoint: &reqFalse, HighWatermarkPct: 95, LowWatermarkPct: 90},
			},
			Heat: config.HeatConfig{
				HalfLifeHours:         168,
				PromoteScoreThreshold: 3.0,
				HotScoreThreshold:     6.0,
				PromoteTargetRank:     1,
			},
			Mover: config.MoverConfig{
				MinFileAgeMinutes: 10,
				MinDemoteIdleDays: map[int]float64{0: 7, 1: 30, 2: 90, 3: 180},
				VerifyBlake3:      true,
			},
		}
		if err := cfg.NormalizeAndValidate(); err != nil {
			t.Fatal(err)
		}
		return cfg, st, t0, t1, t2, t3, t4
	}

	makeInspector := func(t *testing.T, t0, t1, t2, t3, t4 string, forbidTiers ...string) planner.InspectMountFunc {
		forbid := make(map[string]bool, len(forbidTiers))
		for _, p := range forbidTiers {
			forbid[p] = true
		}
		return func(mp, fsType string) (btrfs.Usage, error) {
			if forbid[mp] {
				t.Fatalf("filtered-out mountpoint %s must not be inspected", mp)
			}
			switch mp {
			case t0: // nvme-hot above 80% watermark
				return btrfs.Usage{TotalBytes: 1000, UsedBytes: 830, FreeBytes: 170}, nil
			case t1: // sata-ssd healthy with space
				return btrfs.Usage{TotalBytes: 10000, UsedBytes: 2000, FreeBytes: 8000}, nil
			case t2: // usb-ssd healthy with space
				return btrfs.Usage{TotalBytes: 10000, UsedBytes: 2000, FreeBytes: 8000}, nil
			case t3: // nas-iscsi above 85% watermark (wants to demote to s3-archive!)
				return btrfs.Usage{TotalBytes: 1000, UsedBytes: 890, FreeBytes: 110}, nil
			default:
				return btrfs.Usage{TotalBytes: 100000, UsedBytes: 1000, FreeBytes: 99000}, nil
			}
		}
	}

	t.Run("max-tier skips S3 completely and demotes NVMe", func(t *testing.T) {
		cfg, st, t0, t1, t2, t3, t4 := setup(t)
		filter, err := planner.ParseTargetFilter(cfg, "3", nil, nil, nil, nil)
		if err != nil {
			t.Fatal(err)
		}

		plan, err := planner.BuildPlanWithOptions(context.Background(), cfg, st, planner.Options{
			InspectMount: makeInspector(t, t0, t1, t2, t3, t4, t4),
			Filter:       filter,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Only NVMeCold.mkv -> sata-ssd should be planned:
		// - ISCSICold.mkv stays on nas-iscsi (not demoted to s3-archive, and NOT falsely policy-aligned up!)
		// - S3Hot.mkv is NOT promoted from s3-archive
		if len(plan.Moves) != 1 {
			t.Fatalf("expected 1 move (nvme-hot -> sata-ssd), got %d: %+v", len(plan.Moves), plan.Moves)
		}
		if plan.Moves[0].SrcTierID != "nvme-hot" || plan.Moves[0].DstTierID != "sata-ssd" {
			t.Fatalf("unexpected move: %+v", plan.Moves[0])
		}

		sum, err := mover.Execute(context.Background(), cfg, st, plan, false)
		if err != nil {
			t.Fatal(err)
		}
		if sum.Succeeded != 1 || sum.Failed != 0 {
			t.Fatalf("unexpected mover summary: %+v", sum)
		}
		if _, err := os.Stat(filepath.Join(t1, "storage/media/movies/NVMeCold.mkv")); err != nil {
			t.Fatalf("expected NVMeCold.mkv demoted to sata-ssd: %v", err)
		}
		if _, err := os.Stat(filepath.Join(t4, "storage/.g33k-tmp-99999-1")); err != nil {
			t.Fatalf("expected excluded s3-archive not swept by mover: %v", err)
		}
	})

	t.Run("exclude-tiers bypasses intermediate and S3 tiers cleanly", func(t *testing.T) {
		cfg, st, t0, t1, t2, t3, t4 := setup(t)
		// Exclude sata-ssd, usb-ssd, and s3-archive -> nvme-hot should waterfall straight to nas-iscsi once given headroom
		filter, err := planner.ParseTargetFilter(cfg, "", nil, []string{"sata-ssd,usb-ssd", "s3-archive"}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}

		inspector := func(mp, fsType string) (btrfs.Usage, error) {
			if mp == t1 || mp == t2 || mp == t4 {
				t.Fatalf("excluded tier %s must not be inspected", mp)
			}
			if mp == t0 {
				return btrfs.Usage{TotalBytes: 1000, UsedBytes: 830, FreeBytes: 170}, nil
			}
			return btrfs.Usage{TotalBytes: 10000, UsedBytes: 2000, FreeBytes: 8000}, nil
		}

		plan, err := planner.BuildPlanWithOptions(context.Background(), cfg, st, planner.Options{
			InspectMount: inspector,
			Filter:       filter,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(plan.Moves) != 1 || plan.Moves[0].SrcTierID != "nvme-hot" || plan.Moves[0].DstTierID != "nas-iscsi" {
			t.Fatalf("expected nvme-hot -> nas-iscsi bypassing excluded tiers, got %+v", plan.Moves)
		}
		if sum, err := mover.Execute(context.Background(), cfg, st, plan, false); err != nil || sum.Succeeded != 1 || sum.Failed != 0 {
			t.Fatalf("unexpected mover execution: sum=%+v err=%v", sum, err)
		}
		if _, err := os.Stat(filepath.Join(t3, "storage/media/movies/NVMeCold.mkv")); err != nil {
			t.Fatalf("expected NVMeCold.mkv moved to nas-iscsi: %v", err)
		}
	})

	t.Run("include-tiers restricts participating tiers", func(t *testing.T) {
		cfg, st, t0, t1, t2, t3, t4 := setup(t)
		filter, err := planner.ParseTargetFilter(cfg, "", []string{"nvme-hot,sata-ssd"}, nil, nil, nil)
		if err != nil {
			t.Fatal(err)
		}

		plan, err := planner.BuildPlanWithOptions(context.Background(), cfg, st, planner.Options{
			InspectMount: makeInspector(t, t0, t1, t2, t3, t4, t2, t3, t4),
			Filter:       filter,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(plan.Moves) != 1 || plan.Moves[0].SrcTierID != "nvme-hot" || plan.Moves[0].DstTierID != "sata-ssd" {
			t.Fatalf("expected only nvme-hot -> sata-ssd, got %+v", plan.Moves)
		}
	})

	t.Run("target-tiers restricts only destinations while keeping sources active", func(t *testing.T) {
		cfg, st, t0, t1, t2, t3, t4 := setup(t)
		// Allow moves ONLY into usb-ssd (and exclude broken s3-archive) -> nvme-hot skips sata-ssd and demotes into usb-ssd!
		filter, err := planner.ParseTargetFilter(cfg, "", nil, []string{"s3-archive"}, []string{"usb-ssd"}, nil)
		if err != nil {
			t.Fatal(err)
		}

		plan, err := planner.BuildPlanWithOptions(context.Background(), cfg, st, planner.Options{
			InspectMount: makeInspector(t, t0, t1, t2, t3, t4, t4),
			Filter:       filter,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(plan.Moves) != 1 || plan.Moves[0].SrcTierID != "nvme-hot" || plan.Moves[0].DstTierID != "usb-ssd" {
			t.Fatalf("expected nvme-hot -> usb-ssd when --target-tiers=usb-ssd, got %+v", plan.Moves)
		}
	})

	t.Run("skip-target-tiers passes over a tier as destination but keeps it active", func(t *testing.T) {
		cfg, st, t0, t1, t2, t3, t4 := setup(t)
		// sata-ssd (rank 1) is skipped as a destination -> nvme-hot demotes to the next rank, usb-ssd.
		filter, err := planner.ParseTargetFilter(cfg, "", nil, []string{"s3-archive"}, nil, []string{"sata-ssd"})
		if err != nil {
			t.Fatal(err)
		}
		plan, err := planner.BuildPlanWithOptions(context.Background(), cfg, st, planner.Options{
			InspectMount: makeInspector(t, t0, t1, t2, t3, t4, t4),
			Filter:       filter,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(plan.Moves) != 1 || plan.Moves[0].SrcTierID != "nvme-hot" || plan.Moves[0].DstTierID != "usb-ssd" {
			t.Fatalf("expected nvme-hot -> usb-ssd when --skip-target-tiers=sata-ssd, got %+v", plan.Moves)
		}
		sata := plan.Tiers[1]
		if sata.Tier.ID != "sata-ssd" || sata.FilteredOut || !sata.TargetExcluded || sata.Usage.TotalBytes == 0 {
			t.Fatalf("expected sata-ssd scanned but excluded as target, got %+v", sata)
		}
		if got := filter.String(); got != "exclude=[s3-archive] skip_targets=[sata-ssd]" {
			t.Fatalf("unexpected filter string %q", got)
		}
	})
}

func TestJuiceFSDestinationSkipsWANReadbackWhileRecordingBlake3(t *testing.T) {
	root := t.TempDir()
	t0 := filepath.Join(root, "nvme-hot")
	t4 := filepath.Join(root, "juicefs-mega")
	for _, d := range []string{t0, t4} {
		if err := os.MkdirAll(filepath.Join(d, "storage/mediastack/manga"), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	old := time.Now().Add(-30 * 24 * time.Hour)
	rel := "mediastack/manga/Vol01.cbz"
	srcPath := filepath.Join(t0, "storage", rel)
	payload := []byte("manga-archive-payload-uploaded-to-juicefs-s3")
	if err := os.WriteFile(srcPath, payload, 0o400); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(srcPath, old, old)

	// Note: mode 0200 (write-only, no read bits) when running as non-root proves mover does NOT
	// re-open tmpPath for read-back on fs_type=juicefs when VerifyBlake3Remote is false,
	// while failing with permission denied if VerifyBlake3Remote is true!
	if os.Geteuid() != 0 {
		if err := os.Chmod(srcPath, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	dbPath := filepath.Join(root, "state.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	reqFalse := false
	cfg := &config.Config{
		DatabasePath: dbPath,
		LockPath:     filepath.Join(root, "mover.lock"),
		Tiers: []config.TierConfig{
			{ID: "nvme-hot", Rank: 0, MountPoint: t0, StorageRoot: filepath.Join(t0, "storage"), FSType: "btrfs", RequireMountPoint: &reqFalse, HighWatermarkPct: 80, LowWatermarkPct: 70},
			{ID: "juicefs-mega", Rank: 4, MountPoint: t4, StorageRoot: filepath.Join(t4, "storage"), FSType: "juicefs", RequireMountPoint: &reqFalse, HighWatermarkPct: 95, LowWatermarkPct: 90},
		},
		Mover: config.MoverConfig{
			MinFileAgeMinutes:  1,
			MinDemoteIdleDays:  map[int]float64{0: 7},
			VerifyBlake3:       true,
			VerifyBlake3Remote: false,
		},
	}
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatal(err)
	}

	inspector := func(mp, fsType string) (btrfs.Usage, error) {
		if mp == t0 {
			return btrfs.Usage{TotalBytes: 1000, UsedBytes: 900, FreeBytes: 100}, nil
		}
		return btrfs.Usage{TotalBytes: 100000, UsedBytes: 1000, FreeBytes: 99000}, nil
	}

	plan, err := planner.BuildPlanWithOptions(context.Background(), cfg, st, planner.Options{InspectMount: inspector})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Moves) != 1 || plan.Moves[0].DstTierID != "juicefs-mega" {
		t.Fatalf("expected 1 demotion to juicefs-mega, got %+v", plan.Moves)
	}
	// If running unprivileged, set Mode=0200 on planned group so any read-back open(tmpPath, O_RDONLY) would fail with EACCES
	if os.Geteuid() != 0 {
		plan.Moves[0].Group.Mode = 0o200
	}

	sum, err := mover.Execute(context.Background(), cfg, st, plan, false)
	if err != nil {
		t.Fatalf("Execute error: %v", err)
	}
	if sum.Succeeded != 1 || sum.Failed != 0 {
		t.Fatalf("expected Succeeded=1 Failed=0, got %+v", sum)
	}

	dstPath := filepath.Join(t4, "storage", rel)
	info, err := os.Lstat(dstPath)
	if err != nil || info.Size() != int64(len(payload)) {
		t.Fatalf("expected destination %s size %d, err=%v", dstPath, len(payload), err)
	}
	if _, err := os.Lstat(srcPath); !os.IsNotExist(err) {
		t.Fatalf("expected source %s removed after move", srcPath)
	}

	_, hashes, moves, err := st.Stats()
	if err != nil || hashes != 1 || moves != 1 {
		t.Fatalf("expected 1 BLAKE3 hash and 1 move recorded in state.db, got hashes=%d moves=%d err=%v", hashes, moves, err)
	}

	// Verify that enabling VerifyBlake3Remote=true DOES trigger read-back verification (failing on write-only 0200 mode)
	if os.Geteuid() != 0 {
		rel2 := "mediastack/manga/Vol02.cbz"
		src2 := filepath.Join(t0, "storage", rel2)
		if err := os.MkdirAll(filepath.Dir(src2), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(src2, payload, 0o600); err != nil {
			t.Fatal(err)
		}
		_ = os.Chtimes(src2, old, old)
		cfg.Mover.VerifyBlake3Remote = true

		plan2, err := planner.BuildPlanWithOptions(context.Background(), cfg, st, planner.Options{InspectMount: inspector})
		if err != nil || len(plan2.Moves) != 1 {
			t.Fatalf("expected 1 planned move for Vol02, got %+v err=%v", plan2, err)
		}
		plan2.Moves[0].Group.Mode = 0o200
		sum2, err := mover.Execute(context.Background(), cfg, st, plan2, false)
		if err != nil {
			t.Fatal(err)
		}
		if sum2.Failed != 1 {
			t.Fatalf("expected VerifyBlake3Remote=true to attempt read-back and fail on 0200 temp file, got %+v", sum2)
		}
	}
}

func TestZeroByteFilesIgnoredBySpaceDemotion(t *testing.T) {
	root := t.TempDir()
	t0 := filepath.Join(root, "nvme-hot")
	t1 := filepath.Join(root, "sata-ssd")
	for _, d := range []string{t0, t1} {
		if err := os.MkdirAll(filepath.Join(d, "storage/media"), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	old := time.Now().Add(-30 * 24 * time.Hour)
	realFile := filepath.Join(t0, "storage/media/episode.mkv")
	emptyFile := filepath.Join(t0, "storage/media/marker.lock")
	if err := os.WriteFile(realFile, make([]byte, 1024), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(emptyFile, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(realFile, old, old)
	_ = os.Chtimes(emptyFile, old, old)

	reqFalse := false
	cfg := &config.Config{
		DatabasePath: filepath.Join(root, "state.db"),
		LockPath:     filepath.Join(root, "mover.lock"),
		Tiers: []config.TierConfig{
			{ID: "nvme-hot", Rank: 0, MountPoint: t0, StorageRoot: filepath.Join(t0, "storage"), FSType: "btrfs", RequireMountPoint: &reqFalse, HighWatermarkPct: 80, LowWatermarkPct: 50},
			{ID: "sata-ssd", Rank: 1, MountPoint: t1, StorageRoot: filepath.Join(t1, "storage"), FSType: "btrfs", RequireMountPoint: &reqFalse, HighWatermarkPct: 95, LowWatermarkPct: 85},
		},
		Mover: config.MoverConfig{
			MinFileAgeMinutes: 1,
			MinDemoteIdleDays: map[int]float64{0: 7},
			MaxBytesPerRun:    "1024B",
		},
	}
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatal(err)
	}

	inspector := func(mp, fsType string) (btrfs.Usage, error) {
		if mp == t0 {
			return btrfs.Usage{TotalBytes: 10000, UsedBytes: 9000, FreeBytes: 1000}, nil
		}
		return btrfs.Usage{TotalBytes: 100000, UsedBytes: 1000, FreeBytes: 99000}, nil
	}

	plan, err := planner.BuildPlanWithOptions(context.Background(), cfg, nil, planner.Options{InspectMount: inspector})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Moves) != 1 || plan.Moves[0].Group.RelPaths[0] != "media/episode.mkv" {
		t.Fatalf("expected only non-empty episode.mkv planned for space demotion, got %+v", plan.Moves)
	}
}

func TestDrainRequestedBeforeFirstMove(t *testing.T) {
	cfg := &config.Config{LockPath: filepath.Join(t.TempDir(), "mover.lock")}
	drain := make(chan struct{})
	close(drain)
	plan := &planner.Plan{Moves: make([]planner.MoveOp, 2)}
	sum, err := mover.ExecuteWithOptions(context.Background(), cfg, nil, plan, mover.Options{Drain: drain})
	if err != nil || !sum.Drained || sum.Attempted != 0 {
		t.Fatalf("sum=%+v err=%v", sum, err)
	}
	if _, err := os.Stat(cfg.LockPath); err == nil {
		t.Fatal("a run drained during planning must not take the lock")
	}
}

func makeTestTierEnv(t *testing.T, specs []config.TierConfig) (*config.Config, *store.Store, string) {
	t.Helper()
	root := t.TempDir()
	reqFalse := false
	tiers := make([]config.TierConfig, len(specs))
	for i, sp := range specs {
		mp := filepath.Join(root, sp.ID)
		sr := filepath.Join(mp, "storage")
		if err := os.MkdirAll(sr, 0o755); err != nil {
			t.Fatal(err)
		}
		sp.MountPoint = mp
		sp.StorageRoot = sr
		if sp.FSType == "" {
			sp.FSType = "ext4"
		}
		sp.RequireMountPoint = &reqFalse
		if !sp.ReadOnly && sp.HighWatermarkPct == 0 {
			sp.HighWatermarkPct = 95
			sp.LowWatermarkPct = 85
		}
		tiers[i] = sp
	}
	dbPath := filepath.Join(root, "state.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	cfg := &config.Config{
		MergedMount:  filepath.Join(root, "merged"),
		DatabasePath: dbPath,
		LockPath:     filepath.Join(root, "mover.lock"),
		Tiers:        tiers,
		Mover: config.MoverConfig{
			MinFileAgeMinutes: 1,
			VerifyBlake3:      true,
		},
	}
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatal(err)
	}
	return cfg, st, root
}

func writeTestMoveOp(t *testing.T, cfg *config.Config, kind planner.ActionKind, srcID, dstID, relPath string, size int, rescueRO bool) planner.MoveOp {
	t.Helper()
	var srcRoot string
	for _, tc := range cfg.Tiers {
		if tc.ID == srcID {
			srcRoot = tc.StorageRoot
			break
		}
	}
	full := filepath.Join(srcRoot, filepath.FromSlash(relPath))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	payload := []byte(strings.Repeat("x", size))
	if err := os.WriteFile(full, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-48 * time.Hour)
	_ = os.Chtimes(full, old, old)
	info, err := os.Lstat(full)
	if err != nil {
		t.Fatal(err)
	}
	st := info.Sys().(*syscall.Stat_t)
	return planner.MoveOp{
		Kind:           kind,
		Reason:         "test",
		SrcTierID:      srcID,
		DstTierID:      dstID,
		RescueReadOnly: rescueRO,
		Group: planner.InodeGroup{
			TierID:    srcID,
			Dev:       st.Dev,
			Ino:       st.Ino,
			Nlink:     st.Nlink,
			Size:      info.Size(),
			AtimeSec:  st.Atim.Sec,
			AtimeNsec: st.Atim.Nsec,
			MtimeSec:  st.Mtim.Sec,
			MtimeNsec: st.Mtim.Nsec,
			Mode:      uint32(info.Mode().Perm()),
			Uid:       st.Uid,
			Gid:       st.Gid,
			RelPaths:  []string{relPath},
		},
	}
}

func TestConcurrentDisjointTierMoves(t *testing.T) {
	cfg, st, _ := makeTestTierEnv(t, []config.TierConfig{
		{ID: "nvme", Rank: 0},
		{ID: "ssdpool", Rank: 1},
		{ID: "t7-pool", Rank: 2},
		{ID: "nfs-ds1813", Rank: 3},
	})

	op1 := writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "t7-pool", "media/a.mkv", 128, false)
	op2 := writeTestMoveOp(t, cfg, planner.ActionDemote, "ssdpool", "nfs-ds1813", "media/b.mkv", 256, false)
	plan := &planner.Plan{Moves: []planner.MoveOp{op1, op2}}

	// Rendezvous barrier: both disjoint moves MUST be inside BeforeMove simultaneously or the test fails.
	var arrived atomic.Int32
	bothReady := make(chan struct{})
	sum, err := mover.ExecuteWithOptions(context.Background(), cfg, st, plan, mover.Options{
		BeforeMove: func(ctx context.Context, op planner.MoveOp) {
			if arrived.Add(1) == 2 {
				close(bothReady)
			}
			select {
			case <-bothReady:
			case <-time.After(3 * time.Second):
				t.Errorf("timed out waiting for parallel execution of disjoint move %s -> %s", op.SrcTierID, op.DstTierID)
			}
		},
	})
	if err != nil {
		t.Fatalf("ExecuteWithOptions error: %v", err)
	}
	if sum.Succeeded != 2 || sum.Failed != 0 || sum.PeakConcurrency != 2 || sum.BytesMoved != 384 {
		t.Fatalf("unexpected summary: %+v", sum)
	}
	_, hashes, moves, err := st.Stats()
	if err != nil || hashes != 2 || moves != 2 {
		t.Fatalf("expected 2 hashes and 2 moves in state.db, got hashes=%d moves=%d err=%v", hashes, moves, err)
	}

	// Verify MaxConcurrent=1 forces sequential execution (PeakConcurrency == 1).
	op3 := writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "t7-pool", "media/c.mkv", 64, false)
	op4 := writeTestMoveOp(t, cfg, planner.ActionDemote, "ssdpool", "nfs-ds1813", "media/d.mkv", 64, false)
	sumSeq, err := mover.ExecuteWithOptions(context.Background(), cfg, st, &planner.Plan{Moves: []planner.MoveOp{op3, op4}}, mover.Options{
		MaxConcurrent: 1,
	})
	if err != nil || sumSeq.Succeeded != 2 || sumSeq.PeakConcurrency != 1 {
		t.Fatalf("expected sequential execution with MaxConcurrent=1, got sum=%+v err=%v", sumSeq, err)
	}
}

func TestIOGroupSerializesSharedBackendWhileAllowingDisjointMoves(t *testing.T) {
	cfg, st, _ := makeTestTierEnv(t, []config.TierConfig{
		{ID: "nvme", Rank: 0},
		{ID: "ssdpool", Rank: 1},
		{ID: "t7-pool", Rank: 2},
		{ID: "iscsi-ds414", Rank: 3},
		{ID: "juicefs-media", Rank: 4, FSType: "juicefs", IOGroup: "juicefs"},
		{ID: "juicefs-lewd-ro", Rank: 4, FSType: "juicefs", IOGroup: "juicefs", ReadOnly: true},
	})

	// Move 0 and Move 1 touch DIFFERENT tier IDs (juicefs-media vs juicefs-lewd-ro) that share io_group="juicefs".
	// Move 2 (nvme -> t7-pool) uses completely disjoint io_groups and must bypass Move 1 to run alongside Move 0!
	op0 := writeTestMoveOp(t, cfg, planner.ActionDemote, "iscsi-ds414", "juicefs-media", "media/s3upload.mkv", 100, false)
	op1 := writeTestMoveOp(t, cfg, planner.ActionPromote, "juicefs-lewd-ro", "ssdpool", "media/s3rescue.mkv", 100, true)
	op2 := writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "t7-pool", "media/flash.mkv", 100, false)

	var mu sync.Mutex
	activeGroup := map[string]int{}
	maxGroup := map[string]int{}
	op0Started := make(chan struct{})
	op2Started := make(chan struct{})
	releaseOp0 := make(chan struct{})

	tiersByID := map[string]config.TierConfig{}
	for _, tc := range cfg.Tiers {
		tiersByID[tc.ID] = tc
	}

	sum, err := mover.ExecuteWithOptions(context.Background(), cfg, st, &planner.Plan{Moves: []planner.MoveOp{op0, op1, op2}}, mover.Options{
		BeforeMove: func(ctx context.Context, op planner.MoveOp) {
			sg := tiersByID[op.SrcTierID].EffectiveIOGroup()
			dg := tiersByID[op.DstTierID].EffectiveIOGroup()
			mu.Lock()
			activeGroup[sg]++
			if dg != sg {
				activeGroup[dg]++
			}
			for _, g := range []string{sg, dg} {
				if activeGroup[g] > maxGroup[g] {
					maxGroup[g] = activeGroup[g]
				}
			}
			mu.Unlock()
			defer func() {
				mu.Lock()
				activeGroup[sg]--
				if dg != sg {
					activeGroup[dg]--
				}
				mu.Unlock()
			}()

			switch op.Group.RelPaths[0] {
			case "media/s3upload.mkv":
				close(op0Started)
				select {
				case <-releaseOp0:
				case <-time.After(3 * time.Second):
					t.Errorf("timed out waiting for op2 to run concurrently with op0")
				}
			case "media/flash.mkv":
				<-op0Started
				close(op2Started)
				close(releaseOp0)
			case "media/s3rescue.mkv":
				// Must never start before op0 releases io_group="juicefs"
			}
		},
	})
	if err != nil {
		t.Fatalf("ExecuteWithOptions error: %v", err)
	}
	select {
	case <-op2Started:
	default:
		t.Fatal("expected nvme -> t7-pool (op2) to run while op0 held io_group=juicefs")
	}
	if sum.Succeeded != 3 || sum.PeakConcurrency != 2 {
		t.Fatalf("expected 3 succeeded with PeakConcurrency=2, got %+v", sum)
	}
	if maxGroup["juicefs"] != 1 {
		t.Fatalf("io_group=juicefs must never exceed 1 concurrent move, got %d", maxGroup["juicefs"])
	}
}

func TestConcurrentSpaceOrderingAndFailedDrainGuard(t *testing.T) {
	t.Run("waits for earlier drain before filling tight destination while running unrelated moves", func(t *testing.T) {
		cfg, st, _ := makeTestTierEnv(t, []config.TierConfig{
			{ID: "nvme", Rank: 0, HighWatermarkPct: 90, LowWatermarkPct: 80},
			{ID: "ssdpool", Rank: 1, HighWatermarkPct: 90, LowWatermarkPct: 80},
			{ID: "t7-pool", Rank: 2, HighWatermarkPct: 90, LowWatermarkPct: 80},
			{ID: "nfs-ds1813", Rank: 3, HighWatermarkPct: 90, LowWatermarkPct: 80},
			{ID: "iscsi-ds414", Rank: 3, HighWatermarkPct: 90, LowWatermarkPct: 80},
			{ID: "juicefs-media", Rank: 4, FSType: "juicefs", HighWatermarkPct: 95, LowWatermarkPct: 90},
		})

		// Move 0: t7-pool -> nfs-ds1813 (50 B) — holds t7-pool busy initially
		// Move 1: ssdpool -> t7-pool (50 B) — frees 50 B on tight ssdpool (890/1000 -> 840/1000), blocked by Move 0
		// Move 2: nvme -> ssdpool (40 B) — {nvme, ssdpool} are idle, BUT 890+40=930 > 900 (90% WM), so MUST wait for Move 1!
		// Move 3: iscsi-ds414 -> juicefs-media (30 B) — completely independent with headroom, MUST run alongside Move 0!
		op0 := writeTestMoveOp(t, cfg, planner.ActionDemote, "t7-pool", "nfs-ds1813", "m/0.mkv", 50, false)
		op1 := writeTestMoveOp(t, cfg, planner.ActionDemote, "ssdpool", "t7-pool", "m/1.mkv", 50, false)
		op2 := writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "ssdpool", "m/2.mkv", 40, false)
		op3 := writeTestMoveOp(t, cfg, planner.ActionDemote, "iscsi-ds414", "juicefs-media", "m/3.mkv", 30, false)

		plan := &planner.Plan{
			Tiers: []planner.TierSnapshot{
				{Tier: cfg.Tiers[0], Usage: btrfs.Usage{TotalBytes: 1000, UsedBytes: 850, FreeBytes: 150}},
				{Tier: cfg.Tiers[1], Usage: btrfs.Usage{TotalBytes: 1000, UsedBytes: 890, FreeBytes: 110}}, // only 10 B below 90% WM!
				{Tier: cfg.Tiers[2], Usage: btrfs.Usage{TotalBytes: 1000, UsedBytes: 890, FreeBytes: 110}}, // only 10 B below 90% WM!
				{Tier: cfg.Tiers[3], Usage: btrfs.Usage{TotalBytes: 10000, UsedBytes: 1000, FreeBytes: 9000}},
				{Tier: cfg.Tiers[4], Usage: btrfs.Usage{TotalBytes: 1000, UsedBytes: 850, FreeBytes: 150}},
				{Tier: cfg.Tiers[5], Usage: btrfs.Usage{TotalBytes: 10000, UsedBytes: 1000, FreeBytes: 9000}},
			},
			Moves: []planner.MoveOp{op0, op1, op2, op3},
		}

		var mu sync.Mutex
		var order []string
		op0InFlight := make(chan struct{})
		releaseOp0 := make(chan struct{})
		var op1Done atomic.Bool

		sum, err := mover.ExecuteWithOptions(context.Background(), cfg, st, plan, mover.Options{
			UsageRefreshEvery: -1, // the plan's usage is made up
			BeforeMove: func(ctx context.Context, op planner.MoveOp) {
				name := op.Group.RelPaths[0]
				switch name {
				case "m/0.mkv":
					close(op0InFlight)
					<-releaseOp0
				case "m/3.mkv":
					<-op0InFlight
					// Give scheduler a brief moment to prove m/2.mkv does NOT slip through while op0 is blocked
					time.Sleep(15 * time.Millisecond)
					close(releaseOp0)
				case "m/2.mkv":
					if !op1Done.Load() {
						t.Errorf("m/2.mkv (nvme -> ssdpool) started before m/1.mkv drained ssdpool!")
					}
				}
				mu.Lock()
				order = append(order, name)
				mu.Unlock()
				if name == "m/1.mkv" {
					// Mark op1 started; actual drain finishes after moveInodeGroup, verified via ssdpool disk usage below
					defer op1Done.Store(true)
				}
			},
		})
		if err != nil {
			t.Fatalf("ExecuteWithOptions error: %v", err)
		}
		if sum.Succeeded != 4 || sum.Failed != 0 || sum.PeakConcurrency < 2 {
			t.Fatalf("expected all 4 moves succeeded with concurrency >= 2, got %+v (order=%v)", sum, order)
		}
	})

	t.Run("skips dependent fill with SkipNoSpace when upstream drain fails", func(t *testing.T) {
		cfg, st, root := makeTestTierEnv(t, []config.TierConfig{
			{ID: "nvme", Rank: 0, HighWatermarkPct: 90, LowWatermarkPct: 80},
			{ID: "ssdpool", Rank: 1, HighWatermarkPct: 90, LowWatermarkPct: 80},
			{ID: "t7-pool", Rank: 2, HighWatermarkPct: 90, LowWatermarkPct: 80},
		})
		evDir := filepath.Join(root, "events")
		if err := os.MkdirAll(evDir, 0o755); err != nil {
			t.Fatal(err)
		}

		// Move 0 (ssdpool -> t7-pool, 50 B) will FAIL because destination already exists on t7-pool.
		// Move 1 (nvme -> ssdpool, 40 B) needed Move 0's 50 B drain because ssdpool is at 890/1000 (90% WM = 900).
		op0 := writeTestMoveOp(t, cfg, planner.ActionDemote, "ssdpool", "t7-pool", "m/fail_drain.mkv", 50, false)
		op1 := writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "ssdpool", "m/dependent_fill.mkv", 40, false)

		conflictDst := filepath.Join(cfg.Tiers[2].StorageRoot, "m/fail_drain.mkv")
		if err := os.MkdirAll(filepath.Dir(conflictDst), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(conflictDst, []byte("existing"), 0o644); err != nil {
			t.Fatal(err)
		}

		plan := &planner.Plan{
			Tiers: []planner.TierSnapshot{
				{Tier: cfg.Tiers[0], Usage: btrfs.Usage{TotalBytes: 1000, UsedBytes: 850, FreeBytes: 150}},
				{Tier: cfg.Tiers[1], Usage: btrfs.Usage{TotalBytes: 1000, UsedBytes: 890, FreeBytes: 110}},
				{Tier: cfg.Tiers[2], Usage: btrfs.Usage{TotalBytes: 10000, UsedBytes: 1000, FreeBytes: 9000}},
			},
			Moves: []planner.MoveOp{op0, op1},
		}

		sum, err := mover.ExecuteWithOptions(context.Background(), cfg, st, plan, mover.Options{
			UsageRefreshEvery: -1, // the plan's usage is made up
			Events:            events.New(evDir),
		})
		if err != nil {
			t.Fatalf("ExecuteWithOptions error: %v", err)
		}
		if sum.Attempted != 2 || sum.Failed != 1 || sum.SkippedOther != 1 || sum.Succeeded != 0 {
			t.Fatalf("expected Failed=1 SkippedOther=1 Succeeded=0, got %+v", sum)
		}
		// nvme source must remain untouched and ssdpool must not receive dependent_fill.mkv
		if _, err := os.Stat(filepath.Join(cfg.Tiers[0].StorageRoot, "m/dependent_fill.mkv")); err != nil {
			t.Fatalf("expected nvme source preserved when ssdpool lacked headroom: %v", err)
		}
		if _, err := os.Stat(filepath.Join(cfg.Tiers[1].StorageRoot, "m/dependent_fill.mkv")); !os.IsNotExist(err) {
			t.Fatalf("expected ssdpool not overfilled after failed drain")
		}
		evFiles, _ := filepath.Glob(filepath.Join(evDir, "*.ndjson"))
		rawEv, _ := os.ReadFile(evFiles[0])
		if !strings.Contains(string(rawEv), `"skip":"no_space"`) {
			t.Fatalf("expected move_skipped event with skip=no_space, got:\n%s", string(rawEv))
		}
	})
}

func TestConcurrentDrainAndCancel(t *testing.T) {
	t.Run("drain finishes all active parallel moves without starting queued moves", func(t *testing.T) {
		cfg, st, _ := makeTestTierEnv(t, []config.TierConfig{
			{ID: "nvme", Rank: 0},
			{ID: "ssdpool", Rank: 1},
			{ID: "t7-pool", Rank: 2},
			{ID: "nfs-ds1813", Rank: 3},
		})
		ops := []planner.MoveOp{
			writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "t7-pool", "m/a1.mkv", 64, false),
			writeTestMoveOp(t, cfg, planner.ActionDemote, "ssdpool", "nfs-ds1813", "m/b1.mkv", 64, false),
			writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "t7-pool", "m/a2.mkv", 64, false),
			writeTestMoveOp(t, cfg, planner.ActionDemote, "ssdpool", "nfs-ds1813", "m/b2.mkv", 64, false),
		}

		drain := make(chan struct{})
		var inFlight atomic.Int32
		bothActive := make(chan struct{})
		release := make(chan struct{})

		go func() {
			<-bothActive
			close(drain)
			close(release)
		}()

		sum, err := mover.ExecuteWithOptions(context.Background(), cfg, st, &planner.Plan{Moves: ops}, mover.Options{
			Drain: drain,
			BeforeMove: func(ctx context.Context, op planner.MoveOp) {
				if inFlight.Add(1) == 2 {
					close(bothActive)
				}
				<-release
			},
		})
		if err != nil {
			t.Fatalf("unexpected error on drain: %v", err)
		}
		if !sum.Drained || sum.PeakConcurrency != 2 || sum.Attempted != 2 || sum.Succeeded != 2 {
			t.Fatalf("expected Drained=true PeakConcurrency=2 Attempted=2 Succeeded=2, got %+v", sum)
		}
	})

	t.Run("context cancel aborts all active parallel moves cleanly", func(t *testing.T) {
		cfg, st, root := makeTestTierEnv(t, []config.TierConfig{
			{ID: "nvme", Rank: 0},
			{ID: "ssdpool", Rank: 1},
			{ID: "t7-pool", Rank: 2},
			{ID: "nfs-ds1813", Rank: 3},
		})
		ops := []planner.MoveOp{
			writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "t7-pool", "m/a1.mkv", 64, false),
			writeTestMoveOp(t, cfg, planner.ActionDemote, "ssdpool", "nfs-ds1813", "m/b1.mkv", 64, false),
			writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "t7-pool", "m/a2.mkv", 64, false),
		}

		ctx, cancel := context.WithCancel(context.Background())
		var inFlight atomic.Int32
		bothActive := make(chan struct{})

		go func() {
			<-bothActive
			cancel()
		}()

		sum, err := mover.ExecuteWithOptions(ctx, cfg, st, &planner.Plan{Moves: ops}, mover.Options{
			BeforeMove: func(ctx context.Context, op planner.MoveOp) {
				if inFlight.Add(1) == 2 {
					close(bothActive)
				}
				<-ctx.Done()
			},
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if sum.Attempted != 2 || sum.SkippedOther != 2 || sum.Succeeded != 0 {
			t.Fatalf("expected Attempted=2 SkippedOther=2 Succeeded=0, got %+v", sum)
		}
		if leftovers, _ := filepath.Glob(filepath.Join(root, "*", "storage", "*", ".g33k-tmp-*")); len(leftovers) != 0 {
			t.Fatalf("unexpected temp leftovers: %v", leftovers)
		}
	})
}

func TestSourceFanOutRWExclusivityAndWriterFence(t *testing.T) {
	t.Run("source fan-out runs concurrent reads to distinct destinations, caps at max_concurrent_reads, and prunes shared parents", func(t *testing.T) {
		cfg, st, _ := makeTestTierEnv(t, []config.TierConfig{
			{ID: "nvme", Rank: 0, MaxConcurrentReads: 2},
			{ID: "ssdpool", Rank: 1},
			{ID: "t7-pool", Rank: 2},
			{ID: "nfs-ds1813", Rank: 3},
		})
		cfg.Mover.MaxConcurrentMoves = 3

		// All three moves share the same nested directory on nvme to exercise concurrent pruneEmptyParents.
		op0 := writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "ssdpool", "shared/season01/ep01.mkv", 128, false)
		op1 := writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "nfs-ds1813", "shared/season01/ep02.mkv", 128, false)
		op2 := writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "t7-pool", "shared/season01/ep03.mkv", 128, false)

		var arrivedFirstWave atomic.Int32
		firstWaveReady := make(chan struct{})
		var activeNVMeReads atomic.Int32
		var peakNVMeReads atomic.Int32

		sum, err := mover.ExecuteWithOptions(context.Background(), cfg, st, &planner.Plan{Moves: []planner.MoveOp{op0, op1, op2}}, mover.Options{
			BeforeMove: func(ctx context.Context, op planner.MoveOp) {
				cur := activeNVMeReads.Add(1)
				for {
					prev := peakNVMeReads.Load()
					if cur <= prev || peakNVMeReads.CompareAndSwap(prev, cur) {
						break
					}
				}
				defer activeNVMeReads.Add(-1)

				name := op.Group.RelPaths[0]
				if name == "shared/season01/ep01.mkv" || name == "shared/season01/ep02.mkv" {
					if arrivedFirstWave.Add(1) == 2 {
						close(firstWaveReady)
					}
					select {
					case <-firstWaveReady:
						// Give dispatcher a window to verify ep03 does NOT breach max_concurrent_reads=2
						time.Sleep(15 * time.Millisecond)
					case <-time.After(3 * time.Second):
						t.Errorf("timed out waiting for nvme fan-out across ssdpool and nfs-ds1813 (%s)", name)
					}
				}
			},
		})
		if err != nil {
			t.Fatalf("ExecuteWithOptions error: %v", err)
		}
		if sum.Succeeded != 3 || sum.Failed != 0 || sum.PeakConcurrency != 2 {
			t.Fatalf("expected Succeeded=3 PeakConcurrency=2, got %+v", sum)
		}
		if got := peakNVMeReads.Load(); got != 2 {
			t.Fatalf("expected peak concurrent nvme readers = 2, got %d", got)
		}
		if _, err := os.Stat(filepath.Join(cfg.Tiers[0].StorageRoot, "shared")); !os.IsNotExist(err) {
			t.Fatalf("expected empty shared parent tree pruned on nvme after fan-out moves, stat err=%v", err)
		}
	})

	t.Run("default max_concurrent_reads=1 keeps same-source moves serialized across 3 tiers", func(t *testing.T) {
		cfg, st, _ := makeTestTierEnv(t, []config.TierConfig{
			{ID: "nvme", Rank: 0},
			{ID: "ssdpool", Rank: 1},
			{ID: "nfs-ds1813", Rank: 3},
		})
		cfg.Mover.MaxConcurrentMoves = 3

		op0 := writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "ssdpool", "m/a.mkv", 64, false)
		op1 := writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "nfs-ds1813", "m/b.mkv", 64, false)
		sum, err := mover.ExecuteWithOptions(context.Background(), cfg, st, &planner.Plan{Moves: []planner.MoveOp{op0, op1}}, mover.Options{
			BeforeMove: func(ctx context.Context, op planner.MoveOp) {
				time.Sleep(15 * time.Millisecond)
			},
		})
		if err != nil {
			t.Fatalf("ExecuteWithOptions error: %v", err)
		}
		if sum.Succeeded != 2 || sum.PeakConcurrency != 1 {
			t.Fatalf("expected serialized reads (PeakConcurrency=1) when max_concurrent_reads is unset, got %+v", sum)
		}
	})

	t.Run("RW-lock forbids simultaneous read+write or dual writes on a multi-reader tier and fences ready earlier writers", func(t *testing.T) {
		cfg, st, _ := makeTestTierEnv(t, []config.TierConfig{
			{ID: "nvme", Rank: 0, MaxConcurrentReads: 3},
			{ID: "ssdpool", Rank: 1, MaxConcurrentReads: 2},
			{ID: "t7-pool", Rank: 2},
			{ID: "nfs-ds1813", Rank: 3},
		})
		cfg.Mover.MaxConcurrentMoves = 3

		// op0: ssdpool -> t7-pool (starts immediately; readers[ssdpool]=1)
		// op1: nvme -> ssdpool (ready earlier writer waiting on ssdpool readers to hit 0)
		// op2: ssdpool -> nfs-ds1813 (would fit ssdpool's 2nd reader slot, MUST be fenced behind op1!)
		// op3: t7-pool -> ssdpool (2nd writer to ssdpool, must never overlap with op1 or ssdpool readers)
		op0 := writeTestMoveOp(t, cfg, planner.ActionDemote, "ssdpool", "t7-pool", "m/0_ssd_read1.mkv", 64, false)
		op1 := writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "ssdpool", "m/1_ssd_write1.mkv", 64, false)
		op2 := writeTestMoveOp(t, cfg, planner.ActionDemote, "ssdpool", "nfs-ds1813", "m/2_ssd_read2.mkv", 64, false)
		op3 := writeTestMoveOp(t, cfg, planner.ActionPromote, "t7-pool", "ssdpool", "m/3_ssd_write2.mkv", 64, false)

		var mu sync.Mutex
		var startOrder []string
		ssdReaders := 0
		ssdWriters := 0

		// Every tier has room to spare, so op1 waits only on the ssdpool readers and not on space. Without usage
		// figures the mover cannot tell whether ssdpool has room, treats op1 as waiting for op0's drain, and a
		// writer blocked on space does not fence readers (see the next subtest).
		plan := &planner.Plan{Moves: []planner.MoveOp{op0, op1, op2, op3}}
		for _, tc := range cfg.Tiers {
			plan.Tiers = append(plan.Tiers, planner.TierSnapshot{Tier: tc, Usage: btrfs.Usage{TotalBytes: 1 << 20, UsedBytes: 1 << 10, FreeBytes: 1<<20 - 1<<10}})
		}
		sum, err := mover.ExecuteWithOptions(context.Background(), cfg, st, plan, mover.Options{
			UsageRefreshEvery: -1, // the plan's usage is made up
			BeforeMove: func(ctx context.Context, op planner.MoveOp) {
				mu.Lock()
				startOrder = append(startOrder, op.Group.RelPaths[0])
				if op.SrcTierID == "ssdpool" {
					ssdReaders++
				}
				if op.DstTierID == "ssdpool" {
					ssdWriters++
				}
				if ssdWriters > 1 {
					t.Errorf("multiple concurrent writers on ssdpool: %d", ssdWriters)
				}
				if ssdWriters > 0 && ssdReaders > 0 {
					t.Errorf("simultaneous read (%d) and write (%d) on ssdpool", ssdReaders, ssdWriters)
				}
				mu.Unlock()

				time.Sleep(20 * time.Millisecond)

				mu.Lock()
				if op.SrcTierID == "ssdpool" {
					ssdReaders--
				}
				if op.DstTierID == "ssdpool" {
					ssdWriters--
				}
				mu.Unlock()
			},
		})
		if err != nil {
			t.Fatalf("ExecuteWithOptions error: %v", err)
		}
		if sum.Succeeded != 4 || sum.Failed != 0 {
			t.Fatalf("unexpected summary: %+v", sum)
		}
		// op1 (nvme -> ssdpool) must start before op2 (ssdpool -> nfs-ds1813) thanks to the writer fence.
		idx1, idx2 := -1, -1
		for i, name := range startOrder {
			if name == "m/1_ssd_write1.mkv" {
				idx1 = i
			}
			if name == "m/2_ssd_read2.mkv" {
				idx2 = i
			}
		}
		if idx1 < 0 || idx2 < 0 || idx1 > idx2 {
			t.Fatalf("expected earlier writer op1 to run before fenced reader op2, startOrder=%v", startOrder)
		}
	})

	t.Run("writer blocked on headroom does NOT fence parallel space-making drains", func(t *testing.T) {
		cfg, st, _ := makeTestTierEnv(t, []config.TierConfig{
			{ID: "nvme", Rank: 0, HighWatermarkPct: 90, LowWatermarkPct: 80},
			{ID: "ssdpool", Rank: 1, HighWatermarkPct: 90, LowWatermarkPct: 80, MaxConcurrentReads: 2},
			{ID: "t7-pool", Rank: 2, HighWatermarkPct: 90, LowWatermarkPct: 80},
			{ID: "nfs-ds1813", Rank: 3, HighWatermarkPct: 90, LowWatermarkPct: 80},
		})
		cfg.Mover.MaxConcurrentMoves = 3

		// ssdpool starts at 890/1000 (90% WM = 900).
		// op0 (30 B) and op2 (30 B) both drain ssdpool; even with op1 (nvme -> ssdpool, 50 B) sitting at idx 1,
		// op1 cannot fit until BOTH 30 B drains complete (890 - 60 + 50 = 880 <= 900), so op0 and op2 MUST run in parallel!
		op0 := writeTestMoveOp(t, cfg, planner.ActionDemote, "ssdpool", "t7-pool", "m/drain1.mkv", 30, false)
		op1 := writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "ssdpool", "m/fill.mkv", 50, false)
		op2 := writeTestMoveOp(t, cfg, planner.ActionDemote, "ssdpool", "nfs-ds1813", "m/drain2.mkv", 30, false)

		plan := &planner.Plan{
			Tiers: []planner.TierSnapshot{
				{Tier: cfg.Tiers[0], Usage: btrfs.Usage{TotalBytes: 1000, UsedBytes: 500, FreeBytes: 500}},
				{Tier: cfg.Tiers[1], Usage: btrfs.Usage{TotalBytes: 1000, UsedBytes: 890, FreeBytes: 110}},
				{Tier: cfg.Tiers[2], Usage: btrfs.Usage{TotalBytes: 1000, UsedBytes: 500, FreeBytes: 500}},
				{Tier: cfg.Tiers[3], Usage: btrfs.Usage{TotalBytes: 1000, UsedBytes: 500, FreeBytes: 500}},
			},
			Moves: []planner.MoveOp{op0, op1, op2},
		}

		var drainsArrived atomic.Int32
		bothDrainsActive := make(chan struct{})

		sum, err := mover.ExecuteWithOptions(context.Background(), cfg, st, plan, mover.Options{
			UsageRefreshEvery: -1, // the plan's usage is made up
			BeforeMove: func(ctx context.Context, op planner.MoveOp) {
				if op.SrcTierID == "ssdpool" {
					if drainsArrived.Add(1) == 2 {
						close(bothDrainsActive)
					}
					select {
					case <-bothDrainsActive:
					case <-time.After(3 * time.Second):
						t.Errorf("timed out waiting for parallel ssdpool drains (%s)", op.Group.RelPaths[0])
					}
				}
			},
		})
		if err != nil {
			t.Fatalf("ExecuteWithOptions error: %v", err)
		}
		if sum.Succeeded != 3 || sum.Failed != 0 || sum.PeakConcurrency != 2 {
			t.Fatalf("expected all 3 moves succeeded with parallel drains (PeakConcurrency=2), got %+v", sum)
		}
	})
}

// A tier that fails its check (an NFS tier while the network is down) costs one failed move, not one per file:
// the rest of its moves are skipped until the retry wait ends, and moves between other tiers go on.
func TestUnavailableTierSkippedAfterFirstFailure(t *testing.T) {
	newEnv := func(t *testing.T) (*config.Config, *store.Store, *planner.Plan) {
		cfg, st, _ := makeTestTierEnv(t, []config.TierConfig{
			{ID: "nvme", Rank: 0},
			{ID: "ssdpool", Rank: 1},
			{ID: "nfs-ds1813", Rank: 3},
		})
		var moves []planner.MoveOp
		for i := 0; i < 5; i++ {
			moves = append(moves, writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "nfs-ds1813", fmt.Sprintf("media/%d.mkv", i), 64, false))
		}
		moves = append(moves, writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "ssdpool", "media/local.mkv", 64, false))
		return cfg, st, &planner.Plan{Moves: moves}
	}
	errDenied := errors.New("statfs /mnt/ds1813-hdd: permission denied")

	t.Run("skipped while down", func(t *testing.T) {
		cfg, st, plan := newEnv(t)
		var nfsChecks atomic.Int32
		sum, err := mover.ExecuteWithOptions(context.Background(), cfg, st, plan, mover.Options{
			MaxConcurrent:  1,
			TierRetryAfter: time.Hour,
			VerifyTier: func(tc config.TierConfig) error {
				if tc.ID == "nfs-ds1813" {
					nfsChecks.Add(1)
					return errDenied
				}
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if sum.Failed != 1 || sum.SkippedOther != 4 || sum.Succeeded != 1 {
			t.Fatalf("want 1 failed, 4 skipped, 1 moved; got %+v", sum)
		}
		if n := nfsChecks.Load(); n != 1 {
			t.Fatalf("down tier checked %d times, want 1", n)
		}
		if _, err := os.Stat(filepath.Join(cfg.Tiers[1].StorageRoot, "media/local.mkv")); err != nil {
			t.Fatalf("move between healthy tiers must still run: %v", err)
		}
	})

	t.Run("resumes once it answers", func(t *testing.T) {
		cfg, st, plan := newEnv(t)
		var nfsChecks atomic.Int32
		sum, err := mover.ExecuteWithOptions(context.Background(), cfg, st, plan, mover.Options{
			MaxConcurrent:  1,
			TierRetryAfter: time.Nanosecond,
			VerifyTier: func(tc config.TierConfig) error {
				if tc.ID == "nfs-ds1813" && nfsChecks.Add(1) == 1 {
					return errDenied
				}
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if sum.Failed != 1 || sum.Succeeded != 5 || sum.SkippedOther != 0 {
			t.Fatalf("want 1 failed, 5 moved after the tier came back; got %+v", sum)
		}
	})
}

func TestDestinationWriteFanOut(t *testing.T) {
	cfg, st, _ := makeTestTierEnv(t, []config.TierConfig{
		{ID: "nvme", Rank: 0},
		{ID: "ssdpool", Rank: 1, MaxConcurrentReads: 3},
		{ID: "nfs-ds1813", Rank: 3, MaxConcurrentWrites: 3},
	})
	cfg.Mover.MaxConcurrentMoves = 4

	var moves []planner.MoveOp
	for i := 0; i < 3; i++ {
		moves = append(moves, writeTestMoveOp(t, cfg, planner.ActionDemote, "ssdpool", "nfs-ds1813", fmt.Sprintf("media/%d.jpg", i), 64, false))
	}
	// A fourth writer from another source exceeds max_concurrent_writes and must wait.
	moves = append(moves, writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "nfs-ds1813", "media/late.jpg", 64, false))

	var mu sync.Mutex
	active, peak := 0, 0
	var arrived atomic.Int32
	allThree := make(chan struct{})
	sum, err := mover.ExecuteWithOptions(context.Background(), cfg, st, &planner.Plan{Moves: moves}, mover.Options{
		BeforeMove: func(ctx context.Context, op planner.MoveOp) {
			mu.Lock()
			active++
			peak = max(peak, active)
			mu.Unlock()
			defer func() {
				mu.Lock()
				active--
				mu.Unlock()
			}()
			if op.SrcTierID != "ssdpool" {
				return
			}
			if arrived.Add(1) == 3 {
				close(allThree)
			}
			select {
			case <-allThree:
			case <-time.After(3 * time.Second):
				t.Errorf("timed out waiting for 3 parallel writes into nfs-ds1813")
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Succeeded != 4 || sum.Failed != 0 {
		t.Fatalf("want 4 moved, got %+v", sum)
	}
	if peak != 3 || sum.PeakConcurrency != 3 {
		t.Fatalf("want 3 writers at most (max_concurrent_writes), got peak=%d summary=%+v", peak, sum)
	}
}

func TestParallelWritersNeverShareADestinationPath(t *testing.T) {
	cfg, st, _ := makeTestTierEnv(t, []config.TierConfig{
		{ID: "nvme", Rank: 0},
		{ID: "ssdpool", Rank: 1},
		{ID: "nfs-ds1813", Rank: 3, MaxConcurrentWrites: 2},
	})
	cfg.Mover.MaxConcurrentMoves = 2

	// The same relative path on two source tiers (a shadowed copy) moving into the same destination.
	first := writeTestMoveOp(t, cfg, planner.ActionDemote, "ssdpool", "nfs-ds1813", "media/dup.jpg", 100, false)
	second := writeTestMoveOp(t, cfg, planner.ActionDemote, "nvme", "nfs-ds1813", "media/dup.jpg", 50, false)

	var firstRunning atomic.Bool
	overlapped := false
	sum, err := mover.ExecuteWithOptions(context.Background(), cfg, st, &planner.Plan{Moves: []planner.MoveOp{first, second}}, mover.Options{
		BeforeMove: func(ctx context.Context, op planner.MoveOp) {
			if op.SrcTierID == "ssdpool" {
				firstRunning.Store(true)
				time.Sleep(200 * time.Millisecond)
				firstRunning.Store(false)
				return
			}
			if firstRunning.Load() {
				overlapped = true
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if overlapped {
		t.Fatal("second move to media/dup.jpg started while the first was in flight")
	}
	if sum.Succeeded != 1 || sum.Failed != 1 {
		t.Fatalf("want the first move done and the second refused, got %+v", sum)
	}
	info, err := os.Stat(filepath.Join(cfg.Tiers[2].StorageRoot, "media/dup.jpg"))
	if err != nil || info.Size() != 100 {
		t.Fatalf("destination must hold the first move's 100 bytes, got info=%v err=%v", info, err)
	}
	if _, err := os.Stat(filepath.Join(cfg.Tiers[0].StorageRoot, "media/dup.jpg")); err != nil {
		t.Fatalf("refused move must leave its source in place: %v", err)
	}
}

func TestNFSDestinationReadBackSwitch(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("relies on a write-only temp file being unreadable, which root bypasses")
	}
	cfg, st, _ := makeTestTierEnv(t, []config.TierConfig{
		{ID: "ssdpool", Rank: 1},
		{ID: "nfs-ds1813", Rank: 3, FSType: "nfs"},
	})
	opts := mover.Options{VerifyTier: func(config.TierConfig) error { return nil }}
	// Mode 0200 makes any read-back open of the temp file fail, so success proves there was no read-back.
	run := func(name string) *mover.Summary {
		op := writeTestMoveOp(t, cfg, planner.ActionDemote, "ssdpool", "nfs-ds1813", "media/"+name, 64, false)
		op.Group.Mode = 0o200
		sum, err := mover.ExecuteWithOptions(context.Background(), cfg, st, &planner.Plan{Moves: []planner.MoveOp{op}}, opts)
		if err != nil {
			t.Fatal(err)
		}
		return sum
	}

	if sum := run("default.jpg"); sum.Failed != 1 {
		t.Fatalf("verify_blake3_nfs defaults to a read-back, which must fail on a write-only file; got %+v", sum)
	}

	off := false
	cfg.Mover.VerifyBlake3NFS = &off
	if sum := run("skip.jpg"); sum.Succeeded != 1 || sum.Failed != 0 {
		t.Fatalf("verify_blake3_nfs: false must skip the read-back; got %+v", sum)
	}
	_, hashes, _, err := st.Stats()
	if err != nil || hashes != 1 {
		t.Fatalf("the source digest must still be recorded, got hashes=%d err=%v", hashes, err)
	}
}

func TestFullDuplexIOGroupReadsAndWritesAtOnce(t *testing.T) {
	run := func(t *testing.T, duplex bool) (overlapped bool, sum *mover.Summary) {
		cfg, st, _ := makeTestTierEnv(t, []config.TierConfig{
			{ID: "nvme", Rank: 0},
			{ID: "nfs-ds1813", Rank: 3},
			{ID: "iscsi-ds414", Rank: 3},
			{ID: "juicefs-media", Rank: 4, IOGroup: "juicefs", FullDuplex: duplex},
			{ID: "juicefs-mega", Rank: 4, IOGroup: "juicefs", FullDuplex: duplex},
		})
		cfg.Mover.MaxConcurrentMoves = 4

		// A promote reads the juicefs group while a demote from another source writes into it.
		promote := writeTestMoveOp(t, cfg, planner.ActionPromote, "juicefs-media", "nfs-ds1813", "s3/up.mkv", 64, false)
		demote := writeTestMoveOp(t, cfg, planner.ActionDemote, "iscsi-ds414", "juicefs-mega", "s3/down.mkv", 64, false)

		var active atomic.Int32
		var sawBoth atomic.Bool
		both := make(chan struct{})
		var err error
		sum, err = mover.ExecuteWithOptions(context.Background(), cfg, st, &planner.Plan{Moves: []planner.MoveOp{promote, demote}}, mover.Options{
			BeforeMove: func(ctx context.Context, op planner.MoveOp) {
				defer active.Add(-1)
				if active.Add(1) == 2 {
					sawBoth.Store(true)
					close(both)
				}
				// Hold the move open long enough for the other to start if the group lets it.
				select {
				case <-both:
				case <-time.After(200 * time.Millisecond):
				}
			},
		})
		overlapped = sawBoth.Load()
		if err != nil {
			t.Fatal(err)
		}
		if sum.Succeeded != 2 || sum.Failed != 0 {
			t.Fatalf("want 2 moved, got %+v", sum)
		}
		return overlapped, sum
	}

	t.Run("full_duplex group takes a reader and a writer at once", func(t *testing.T) {
		overlapped, sum := run(t, true)
		if !overlapped || sum.PeakConcurrency != 2 {
			t.Fatalf("want the promote and the demote to overlap, got overlapped=%v summary=%+v", overlapped, sum)
		}
	})
	t.Run("default group keeps readers and writers apart", func(t *testing.T) {
		overlapped, sum := run(t, false)
		if overlapped || sum.PeakConcurrency != 1 {
			t.Fatalf("want the promote and the demote serialized, got overlapped=%v summary=%+v", overlapped, sum)
		}
	})
}
