package mover_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/mover"
	"github.com/PBXg33k/g33k-storage/internal/planner"
	"github.com/PBXg33k/g33k-storage/internal/store"
)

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
	blob := make([]byte, 4096)
	if err := os.WriteFile(f1, blob, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f2, blob, 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(f1, oneDayAgo, oneDayAgo)
	_ = os.Chtimes(f2, oneDayAgo, oneDayAgo)

	u0, err := btrfs.InspectMount(tier0, "ext4")
	if err != nil {
		t.Fatal(err)
	}
	// Require just 2048 B more free space than currently available so ONLY 1 of the two 4096 B files needs to bypass age!
	actualFree := u0.TotalBytes - u0.UsedBytes
	minFree := fmt.Sprintf("%dB", actualFree+2048)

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
