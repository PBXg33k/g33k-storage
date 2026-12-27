package config_test

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/config"
)

func TestExampleConfigBootSafeMergerFSFstab(t *testing.T) {
	cfgPath := filepath.Join("..", "..", "configs", "g33k-storage.example.yaml")
	cfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("load example config: %v", err)
	}

	reqSpec := cfg.RequiredMergerFSBranchSpec()
	wantReq := "/mnt/nvme-hot/storage=RW:/mnt/sata-ssd/storage=RW"
	if reqSpec != wantReq {
		t.Fatalf("RequiredMergerFSBranchSpec = %q, want %q", reqSpec, wantReq)
	}

	line := cfg.MergerFSFstabLine()
	if !strings.HasPrefix(line, wantReq+"  /mnt/storage  fuse.mergerfs") {
		t.Fatalf("MergerFSFstabLine did not start with core flash branches: %s", line)
	}
	if strings.Contains(line, "mnt-juicefs") {
		t.Fatalf("MergerFSFstabLine must omit non-fstab mnt-juicefs mount units: %s", line)
	}
	if !strings.Contains(line, `x-systemd.after=mnt-usb\x2dssd.mount`) {
		t.Fatalf("MergerFSFstabLine missing optional usb-ssd ordering: %s", line)
	}
}

func TestExampleConfigRuleEvaluation(t *testing.T) {
	cfgPath := filepath.Join("..", "..", "configs", "g33k-storage.example.yaml")
	cfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("load example config: %v", err)
	}

	cases := []struct {
		path     string
		size     int64
		wantMin  int
		wantMax  int
		wantRule string
	}{
		{"ebooks/Author/Book.epub", 5 << 20, 0, 1, "pin-small-random-io-collections"},
		{"photos/catalog-cache/00/preview.mp4", 20 << 20, 0, 1, "pin-photo-catalog-cache"},
		{"photos/catalog-cache/db/manifest.json", 64, 0, 1, "pin-photo-catalog-cache"},
		{"photos/catalog-cache-export/clip.mp4", 20 << 20, 0, 4, "allow-photo-videos-to-s3"},
		{"photos/2026/family-trip/clip.webm", 8 << 20, 0, 4, "allow-photo-videos-to-s3"},
		{"photos/2026/drone/flight.mkv", 900 << 20, 0, 4, "allow-photo-videos-to-s3"},
		{"photos/2026/family-trip/IMG_001.jpg", 9 << 20, 0, 3, "pin-photos-to-local-storage"},
		{"photos/2026/family-trip/IMG_001.xmp", 2048, 0, 3, "pin-photos-to-local-storage"},
		{"photos/2026/scans/album.cbz", 120 << 20, 0, 3, "pin-photos-to-local-storage"},
		{"media/movies/Film/poster.jpg", 2 << 20, 0, 1, "keep-sidecars-and-artwork-on-flash"},
		{"media/movies/Film/Film.mkv", 15 << 30, 0, 4, "default"},
		{"downloads/linux-distro.iso", 4 << 30, 0, 2, "keep-active-downloads-fast"},
		{"backups/postgres/nightly-db.sql.gz", 250 << 20, 2, 4, "cold-backups-off-hot-ssd"},
	}

	for _, tc := range cases {
		lo, hi, rule := cfg.AllowedRankRange(tc.path, tc.size)
		if lo != tc.wantMin || hi != tc.wantMax || rule != tc.wantRule {
			t.Errorf("AllowedRankRange(%q, %d) = [%d..%d] (%s), want [%d..%d] (%s)",
				tc.path, tc.size, lo, hi, rule, tc.wantMin, tc.wantMax, tc.wantRule)
		}
	}
}

func TestStrictConfigValidationRejectsTyposAndEmptyRules(t *testing.T) {
	t.Run("unknown YAML field like path_prefix", func(t *testing.T) {
		raw := []byte(`
tiers:
  - id: nvme-hot
    rank: 0
    mount_point: /mnt/nvme-hot
rules:
  - name: typo-rule
    path_prefix:
      - photos/catalog-cache/
    min_tier_rank: 0
    max_tier_rank: 1
`)
		_, err := config.Parse(raw)
		if err == nil || !strings.Contains(err.Error(), "field path_prefix not found") {
			t.Fatalf("expected unknown field error for path_prefix, got: %v", err)
		}
	})

	t.Run("rule with zero matchers", func(t *testing.T) {
		raw := []byte(`
tiers:
  - id: nvme-hot
    rank: 0
    mount_point: /mnt/nvme-hot
rules:
  - name: empty-rule
    min_tier_rank: 0
    max_tier_rank: 1
`)
		_, err := config.Parse(raw)
		if err == nil || !strings.Contains(err.Error(), "at least one matcher") {
			t.Fatalf("expected empty-matcher error, got: %v", err)
		}
	})

	t.Run("blank path_prefixes entry", func(t *testing.T) {
		raw := []byte(`
tiers:
  - id: nvme-hot
    rank: 0
    mount_point: /mnt/nvme-hot
rules:
  - name: blank-prefix
    path_prefixes:
      - "/"
    min_tier_rank: 0
    max_tier_rank: 1
`)
		_, err := config.Parse(raw)
		if err == nil || !strings.Contains(err.Error(), "empty path_prefixes") {
			t.Fatalf("expected empty path_prefixes error, got: %v", err)
		}
	})

	t.Run("prefix without trailing slash respects segment boundary", func(t *testing.T) {
		raw := []byte(`
tiers:
  - id: nvme-hot
    rank: 0
    mount_point: /mnt/nvme-hot
  - id: s3-archive
    rank: 4
    mount_point: /mnt/s3-archive
rules:
  - name: cache-only
    path_prefixes:
      - photos/catalog-cache
    min_tier_rank: 0
    max_tier_rank: 1
`)
		cfg, err := config.Parse(raw)
		if err != nil {
			t.Fatalf("unexpected parse error: %v", err)
		}
		if _, hi, rule := cfg.AllowedRankRange("photos/catalog-cache/00/file", 100); hi != 1 || rule != "cache-only" {
			t.Fatalf("expected cache-only [0..1], got hi=%d rule=%s", hi, rule)
		}
		if _, hi, rule := cfg.AllowedRankRange("photos/catalog-cache-backup/file", 100); hi != 4 || rule != "default" {
			t.Fatalf("expected sibling dir to fall through to default [0..4], got hi=%d rule=%s", hi, rule)
		}
	})
}

func TestMinFileSizeParsingAndWarnings(t *testing.T) {
	parse := func(t0Extra, t4Extra, rules string) (*config.Config, error) {
		return config.Parse([]byte(`
tiers:
  - id: nvme-hot
    rank: 0
    mount_point: /mnt/nvme-hot
` + t0Extra + `
  - id: s3-archive
    rank: 4
    mount_point: /mnt/s3-archive
` + t4Extra + "\n" + rules))
	}

	for _, tc := range []struct {
		in      string
		want    int64
		wantErr bool
		decimal bool
	}{
		{in: "", want: 0},
		{in: "min_file_size: 0", want: 0},
		{in: "min_file_size: 4MiB", want: 4 << 20},
		{in: "min_file_size: 4 MiB", want: 4 << 20},
		{in: "min_file_size: 4194304", want: 4 << 20},
		{in: "min_file_size: 512B", want: 512},
		{in: "min_file_size: 4MB", want: 4000000, decimal: true},
		{in: "min_file_size: 4M", want: 4000000, decimal: true},
		{in: "min_file_size: huge", wantErr: true},
		{in: "min_file_size: -4MiB", wantErr: true},
		{in: "min_file_size: 4XiB", wantErr: true},
		{in: "min_file_size: 10EiB", wantErr: true}, // overflows a signed file size
	} {
		cfg, err := parse("", "    "+tc.in, "")
		if tc.wantErr {
			if err == nil || !strings.Contains(err.Error(), "s3-archive invalid min_file_size") {
				t.Errorf("%q: expected min_file_size error, got %v", tc.in, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%q: %v", tc.in, err)
			continue
		}
		if err := cfg.NormalizeAndValidate(); err != nil { // run --max-bytes normalizes twice
			t.Errorf("%q: second normalize: %v", tc.in, err)
		}
		if got := cfg.Tiers[1].MinFileSizeParsed; got != tc.want {
			t.Errorf("%q: parsed %d, want %d", tc.in, got, tc.want)
		}
		warns := strings.Join(cfg.Warnings(), "\n")
		if strings.Contains(warns, "decimal unit") != tc.decimal || (!tc.decimal && warns != "") {
			t.Errorf("%q: unexpected warnings: %s", tc.in, warns)
		}
	}

	t.Run("boundary", func(t *testing.T) {
		tier := config.TierConfig{MinFileSizeParsed: 100}
		if tier.AcceptsFileSize(99) || !tier.AcceptsFileSize(100) || !tier.AcceptsFileSize(101) {
			t.Fatal("a file equal to the minimum must be accepted and a smaller one refused")
		}
		if !(config.TierConfig{}).AcceptsFileSize(0) {
			t.Fatal("unset minimum must accept zero-byte files")
		}
	})

	const floor = "    min_file_size: 4MiB"
	const archiveOnlyRule = `rules:
  - name: archive-only
    path_prefixes: [backups/]
    min_tier_rank: 1
    max_tier_rank: 9`
	for _, tc := range []struct {
		name, t0, t4, rules string
		want                []string
	}{
		{"read-only tier", "", floor + "\n    read_only: true", "", []string{"no effect"}},
		{"rule with only floored tiers", "", floor, archiveOnlyRule, []string{`rule "archive-only" (ranks 1..4)`}},
		{"no tier accepts small files", "    min_file_size: 1MiB", floor, "", []string{"default placement (ranks 0..4)", "under 1048576 bytes"}},
		{"rule range without any tier", "", floor, strings.ReplaceAll(archiveOnlyRule, "9", "2"), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := parse(tc.t0, tc.t4, tc.rules)
			if err != nil {
				t.Fatal(err)
			}
			warns := cfg.Warnings()
			if (len(tc.want) == 0) != (len(warns) == 0) {
				t.Fatalf("warnings = %q, want %q", warns, tc.want)
			}
			for _, w := range tc.want {
				if !strings.Contains(strings.Join(warns, "\n"), w) {
					t.Errorf("warnings %q missing %q", warns, w)
				}
			}
		})
	}

	t.Run("does not change rank range", func(t *testing.T) {
		cfg, err := parse("", floor, "")
		if err != nil {
			t.Fatal(err)
		}
		if lo, hi, _ := cfg.AllowedRankRange("a", 1); lo != 0 || hi != 4 {
			t.Fatalf("min_file_size must not narrow the rank range (it would recall existing files), got [%d..%d]", lo, hi)
		}
	})
}

func TestRecallSmallFilesValidation(t *testing.T) {
	parse := func(tier0, tier4, mover string) (*config.Config, error) {
		return config.Parse([]byte("tiers:\n  - {id: hot, rank: 0, mount_point: /a" + tier0 +
			"}\n  - {id: cold, rank: 4, mount_point: /b" + tier4 + "}\n" + mover))
	}
	for _, tc := range []struct{ tier0, tier4, mover, wantErr, wantWarn string }{
		{"", ", min_file_size: 4MiB, recall_small_files: true", "", "", ""},
		{"", ", recall_small_files: true", "", "requires min_file_size", ""},
		{"", ", min_file_size: 0, recall_small_files: true", "", "requires min_file_size", ""},
		{"", ", min_file_size: 4MiB, recall_small_files: true, read_only: true", "", "read_only", ""},
		{"", "", "mover: {max_recall_files_per_run: -1}", "max_recall_files_per_run", ""},
		{", min_file_size: 4MiB, recall_small_files: true", "", "", "", `tier "hot" recall_small_files has no effect`},
		{", min_file_size: 4MiB", ", min_file_size: 4MiB, recall_small_files: true", "", "", `tier "cold" recall_small_files has no effect`},
	} {
		cfg, err := parse(tc.tier0, tc.tier4, tc.mover)
		if tc.wantErr != "" {
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("%+v: got error %v", tc, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%+v: %v", tc, err)
			continue
		}
		if cfg.Mover.MaxRecallFilesPerRun != 20000 {
			t.Errorf("default cap = %d", cfg.Mover.MaxRecallFilesPerRun)
		}
		warns := strings.Join(cfg.Warnings(), "\n")
		if tc.wantWarn == "" && warns != "" || !strings.Contains(warns, tc.wantWarn) {
			t.Errorf("%+v: warnings %q", tc, warns)
		}
	}
}

func TestEventsValidation(t *testing.T) {
	for dir, ok := range map[string]bool{
		"":                       true,
		"/mnt/a/.g33k/events":    true,
		"/mnt/a/storage2/events": true,
		"relative/events":        false,
		"/mnt/a/storage/events":  false,
		"/mnt/a/storage":         false,
		"/mnt/storage/events":    false,
		"/mnt/a/x/../storage/ev": false,
	} {
		c := &config.Config{MergedMount: "/mnt/storage", Events: config.EventsConfig{Dir: dir},
			Tiers: []config.TierConfig{{ID: "a", MountPoint: "/mnt/a", FSType: "btrfs", HighWatermarkPct: 90, LowWatermarkPct: 80}}}
		if err := c.NormalizeAndValidate(); (err == nil) != ok {
			t.Errorf("%q: err=%v", dir, err)
		} else if ok && c.Events.RetentionDays != 90 {
			t.Errorf("retention %d", c.Events.RetentionDays)
		}
	}
}

func TestNetworkTierValidation(t *testing.T) {
	parse := func(extra string) (*config.Config, error) {
		return config.Parse([]byte("tiers:\n  - {id: hot, rank: 0, mount_point: /a, fs_type: btrfs}\n" +
			"  - {id: nas, rank: 3, mount_point: /mnt/nas, fs_type: nfs" + extra + "}\n"))
	}
	cfg, err := parse("")
	if err != nil {
		t.Fatal(err)
	}
	nas := cfg.Tiers[1]
	if !nas.IsNetwork() || !nas.IsOptional() || nas.MinUnallocatedPct != 0 || nas.ProbeTimeoutParsed() != config.DefaultProbeTimeout {
		t.Fatalf("defaults: network=%v optional=%v unalloc=%v timeout=%s", nas.IsNetwork(), nas.IsOptional(), nas.MinUnallocatedPct, nas.ProbeTimeoutParsed())
	}
	if warns := strings.Join(cfg.Warnings(), "\n"); !strings.Contains(warns, `"nas" (fs_type=nfs) has mergerfs_mode=RW`) {
		t.Fatalf("warnings %q", warns)
	}

	cfg, err = parse(", probe_timeout: 5s, mergerfs_mode: NC")
	if err != nil {
		t.Fatal(err)
	}
	if d := cfg.Tiers[1].ProbeTimeoutParsed(); d.Seconds() != 5 {
		t.Fatalf("probe_timeout %s", d)
	}
	if warns := cfg.Warnings(); len(warns) != 0 {
		t.Fatalf("warnings %q", warns)
	}

	cfg, err = parse(", optional: false, mergerfs_mode: NC")
	if err != nil {
		t.Fatal(err)
	}
	if warns := strings.Join(cfg.Warnings(), "\n"); !strings.Contains(warns, "is not optional") {
		t.Fatalf("warnings %q", warns)
	}

	for extra, want := range map[string]string{
		", probe_timeout: 0s":           "invalid probe_timeout",
		", probe_timeout: 10m":          "invalid probe_timeout",
		", probe_timeout: soon":         "invalid probe_timeout",
		", min_unallocated_pct: 5":      "cannot use min_unallocated_pct",
		", bees_unit: beesd@x.service":  "cannot use min_unallocated_pct, min_unallocated_bytes or bees_unit",
		", min_unallocated_bytes: 1GiB": "cannot use min_unallocated_pct",
	} {
		if _, err := parse(extra); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: got %v, want %q", extra, err, want)
		}
	}
	if _, err := config.Parse([]byte("tiers:\n  - {id: hot, rank: 0, mount_point: /a, fs_type: btrfs, probe_timeout: 5s}\n")); err == nil ||
		!strings.Contains(err.Error(), "only applies to network tiers") {
		t.Fatalf("probe_timeout on btrfs: %v", err)
	}
}

func TestIOGroupAndConcurrencyValidation(t *testing.T) {
	raw := []byte(`
tiers:
  - {id: nvme, rank: 0, mount_point: /mnt/nvme, fs_type: btrfs}
  - {id: ssdpool, rank: 1, mount_point: /mnt/ssd, fs_type: btrfs}
  - {id: t7-pool, rank: 2, mount_point: /mnt/t7, fs_type: btrfs}
  - {id: nfs-ds1813, rank: 3, mount_point: /mnt/nfs, fs_type: nfs, mergerfs_mode: NC}
  - {id: iscsi-ds414, rank: 3, mount_point: /mnt/iscsi, fs_type: btrfs}
  - {id: jfs-media, rank: 4, mount_point: /mnt/jfs1, fs_type: juicefs, io_group: " juicefs "}
  - {id: jfs-lewd, rank: 4, mount_point: /mnt/jfs2, fs_type: juicefs, io_group: juicefs, read_only: true}
`)
	cfg, err := config.Parse(raw)
	if err != nil {
		t.Fatalf("unexpected parse error: %v", err)
	}
	if got := cfg.Tiers[0].EffectiveIOGroup(); got != "nvme" {
		t.Fatalf("default EffectiveIOGroup = %q, want nvme", got)
	}
	if got := cfg.Tiers[5].EffectiveIOGroup(); got != "juicefs" {
		t.Fatalf("trimmed EffectiveIOGroup = %q, want juicefs", got)
	}
	// 6 unique io_groups (nvme, ssdpool, t7-pool, nfs-ds1813, iscsi-ds414, juicefs) -> 3 parallel disjoint pairs
	if got := cfg.EffectiveMaxConcurrentMoves(); got != 3 {
		t.Fatalf("auto EffectiveMaxConcurrentMoves = %d, want 3", got)
	}

	cfg.Mover.MaxConcurrentMoves = 2
	if got := cfg.EffectiveMaxConcurrentMoves(); got != 2 {
		t.Fatalf("explicit EffectiveMaxConcurrentMoves = %d, want 2", got)
	}

	if _, err := config.Parse([]byte("tiers:\n  - {id: hot, rank: 0, mount_point: /a}\nmover:\n  max_concurrent_moves: -1\n")); err == nil ||
		!strings.Contains(err.Error(), "max_concurrent_moves") {
		t.Fatalf("expected error for negative max_concurrent_moves, got %v", err)
	}

	if _, err := config.Parse([]byte("tiers:\n  - {id: hot, rank: 0, mount_point: /a, max_concurrent_reads: -1}\n")); err == nil ||
		!strings.Contains(err.Error(), "max_concurrent_reads") {
		t.Fatalf("expected error for negative max_concurrent_reads, got %v", err)
	}

	// 3-tier topology with max_concurrent_reads=2 on nvme: 1 source can fan out to 2 distinct destinations -> auto=2 (not 3/2=1).
	fanOutCfg, err := config.Parse([]byte(`
tiers:
  - {id: nvme, rank: 0, mount_point: /mnt/nvme, fs_type: btrfs, max_concurrent_reads: 2}
  - {id: ssdpool, rank: 1, mount_point: /mnt/ssd, fs_type: btrfs}
  - {id: nfs-ds1813, rank: 3, mount_point: /mnt/nfs, fs_type: nfs, mergerfs_mode: NC}
`))
	if err != nil {
		t.Fatalf("unexpected parse error for 3-tier fan-out config: %v", err)
	}
	if got := fanOutCfg.EffectiveMaxConcurrentMoves(); got != 2 {
		t.Fatalf("3-tier fan-out EffectiveMaxConcurrentMoves = %d, want 2", got)
	}

	// Conflicting max_concurrent_reads inside one io_group clamps to the tightest member and emits a warning.
	conflictCfg, err := config.Parse([]byte(`
tiers:
  - {id: nvme, rank: 0, mount_point: /mnt/nvme, fs_type: btrfs}
  - {id: jfs-a, rank: 4, mount_point: /mnt/jfs1, fs_type: juicefs, io_group: juicefs, max_concurrent_reads: 3}
  - {id: jfs-b, rank: 4, mount_point: /mnt/jfs2, fs_type: juicefs, io_group: juicefs, read_only: true}
`))
	if err != nil {
		t.Fatalf("unexpected parse error for io_group conflict config: %v", err)
	}
	if got := conflictCfg.IOGroupMaxConcurrentReads()["juicefs"]; got != 1 {
		t.Fatalf("clamped IOGroupMaxConcurrentReads[juicefs] = %d, want 1", got)
	}
	if warns := strings.Join(conflictCfg.Warnings(), "\n"); !strings.Contains(warns, `io_group "juicefs"`) {
		t.Fatalf("expected conflict warning for io_group juicefs, got %q", warns)
	}
}

func TestMaxConcurrentWrites(t *testing.T) {
	if _, err := config.Parse([]byte("tiers:\n  - {id: hot, rank: 0, mount_point: /a, max_concurrent_writes: -1}\n")); err == nil ||
		!strings.Contains(err.Error(), "max_concurrent_writes") {
		t.Fatalf("expected error for negative max_concurrent_writes, got %v", err)
	}

	// One source reading 4-wide into an NFS tier taking 3 writers: auto sizing allows 3 moves, not the 1 that
	// two exclusive groups would give.
	cfg, err := config.Parse([]byte(`
tiers:
  - {id: ssdpool, rank: 1, mount_point: /mnt/ssd, fs_type: btrfs, max_concurrent_reads: 4}
  - {id: nfs-ds1813, rank: 3, mount_point: /mnt/nfs, fs_type: nfs, mergerfs_mode: NC, max_concurrent_writes: 3}
`))
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Tiers[1].EffectiveMaxConcurrentWrites(); got != 3 {
		t.Fatalf("EffectiveMaxConcurrentWrites = %d, want 3", got)
	}
	if got := cfg.Tiers[0].EffectiveMaxConcurrentWrites(); got != 1 {
		t.Fatalf("default EffectiveMaxConcurrentWrites = %d, want 1", got)
	}
	if got := cfg.EffectiveMaxConcurrentMoves(); got != 3 {
		t.Fatalf("auto EffectiveMaxConcurrentMoves = %d, want 3", got)
	}
	if !cfg.Mover.VerifyBlake3NFSEnabled() {
		t.Fatal("verify_blake3_nfs must default to true")
	}

	off, err := config.Parse([]byte(`
tiers:
  - {id: jfs-a, rank: 4, mount_point: /mnt/jfs1, fs_type: juicefs, io_group: juicefs, max_concurrent_writes: 4}
  - {id: jfs-b, rank: 4, mount_point: /mnt/jfs2, fs_type: juicefs, io_group: juicefs}
mover:
  verify_blake3_nfs: false
`))
	if err != nil {
		t.Fatal(err)
	}
	if off.Mover.VerifyBlake3NFSEnabled() {
		t.Fatal("verify_blake3_nfs: false not honoured")
	}
	if got := off.IOGroupMaxConcurrentWrites()["juicefs"]; got != 1 {
		t.Fatalf("clamped IOGroupMaxConcurrentWrites[juicefs] = %d, want 1", got)
	}
	if warns := strings.Join(off.Warnings(), "\n"); !strings.Contains(warns, "different max_concurrent_writes") {
		t.Fatalf("expected max_concurrent_writes conflict warning, got %q", warns)
	}
}

func TestPromoteCeiling(t *testing.T) {
	parse := func(extra string) (*config.Config, error) {
		return config.Parse([]byte("tiers:\n  - {id: hot, rank: 0, mount_point: /a, fs_type: btrfs, high_watermark_pct: 90, low_watermark_pct: 80" + extra + "}\n"))
	}
	cfg, err := parse("")
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Tiers[0].PromoteCeilingPct; got != 80 {
		t.Fatalf("default promote_ceiling_pct = %v, want the low watermark 80", got)
	}
	for extra, ok := range map[string]bool{
		", promote_ceiling_pct: 80": true,
		", promote_ceiling_pct: 85": true,
		", promote_ceiling_pct: 90": true,
		", promote_ceiling_pct: 79": false,
		", promote_ceiling_pct: 91": false,
	} {
		if _, err := parse(extra); (err == nil) != ok {
			t.Errorf("%q: err=%v", extra, err)
		}
	}
}

func TestMaxRunDuration(t *testing.T) {
	parse := func(mover string) (*config.Config, error) {
		return config.Parse([]byte("tiers:\n  - {id: hot, rank: 0, mount_point: /a, fs_type: btrfs, high_watermark_pct: 90, low_watermark_pct: 80}\n" + mover))
	}
	for in, want := range map[string]time.Duration{
		"":                                   0,
		"mover: {max_run_duration: \"\"}\n":  0,
		"mover: {max_run_duration: \"0\"}\n": 0,
		"mover: {max_run_duration: 0s}\n":    0,
		"mover: {max_run_duration: 4h}\n":    4 * time.Hour,
		"mover: {max_run_duration: 90m}\n":   90 * time.Minute,
		"mover: {max_run_duration: 2h30m}\n": 150 * time.Minute,
		"mover: {max_run_duration: 30s}\n":   30 * time.Second,
	} {
		cfg, err := parse(in)
		if err != nil {
			t.Errorf("%q: %v", in, err)
			continue
		}
		if got := cfg.Mover.MaxRunDurationParsed; got != want {
			t.Errorf("%q: MaxRunDurationParsed = %s, want %s", in, got, want)
		}
	}
	for _, in := range []string{
		"mover: {max_run_duration: 4}\n",
		"mover: {max_run_duration: -1h}\n",
		"mover: {max_run_duration: soon}\n",
	} {
		if _, err := parse(in); err == nil {
			t.Errorf("%q: expected an error", in)
		}
	}
}

func TestIdleSource(t *testing.T) {
	parse := func(mover string) (*config.Config, error) {
		return config.Parse([]byte("tiers:\n  - {id: hot, rank: 0, mount_point: /a, fs_type: btrfs, high_watermark_pct: 90, low_watermark_pct: 80}\n" + mover))
	}
	for in, want := range map[string]string{
		"":                              config.IdleSourceAtime,
		"mover: {idle_source: atime}\n": config.IdleSourceAtime,
		"mover: {idle_source: heat}\n":  config.IdleSourceHeat,
		"mover: {idle_source: Heat}\n":  config.IdleSourceHeat,
	} {
		cfg, err := parse(in)
		if err != nil {
			t.Errorf("%q: %v", in, err)
			continue
		}
		if got := cfg.Mover.IdleSource; got != want {
			t.Errorf("%q: IdleSource = %q, want %q", in, got, want)
		}
	}
	if _, err := parse("mover: {idle_source: mtime}\n"); err == nil {
		t.Error("idle_source mtime: want an error")
	}
}

func TestWalkConcurrency(t *testing.T) {
	for _, tc := range []struct {
		fsType string
		set    int
		want   int
		ok     bool
	}{
		{"btrfs", 0, 1, true},
		{"nfs", 0, 16, true},
		{"juicefs", 0, 8, true},
		{"btrfs", 4, 4, true},
		{"nfs", 1, 1, true},
		{"btrfs", -1, 0, false},
		{"btrfs", config.MaxWalkConcurrency + 1, 0, false},
	} {
		tier := config.TierConfig{ID: "a", MountPoint: "/mnt/a", FSType: tc.fsType, HighWatermarkPct: 90, LowWatermarkPct: 80,
			WalkConcurrency: tc.set}
		c := &config.Config{MergedMount: "/mnt/storage", Tiers: []config.TierConfig{tier}}
		err := c.NormalizeAndValidate()
		if tc.ok && err != nil && strings.Contains(err.Error(), "walk_concurrency") || !tc.ok && (err == nil || !strings.Contains(err.Error(), "walk_concurrency")) {
			t.Errorf("%+v: err=%v", tc, err)
			continue
		}
		if tc.ok {
			if got := tier.EffectiveWalkConcurrency(); got != tc.want {
				t.Errorf("%+v: effective %d", tc, got)
			}
		}
	}
}

func TestIOGroupFullDuplexNeedsEveryTier(t *testing.T) {
	c := &config.Config{Tiers: []config.TierConfig{
		{ID: "juicefs-media", IOGroup: "juicefs", FullDuplex: true},
		{ID: "juicefs-mega", IOGroup: "juicefs", FullDuplex: true},
		{ID: "s3-a", IOGroup: "s3", FullDuplex: true},
		{ID: "s3-b", IOGroup: "s3"},
		{ID: "nvme"},
	}}
	got := c.IOGroupFullDuplex()
	if !got["juicefs"] || got["s3"] || got["nvme"] {
		t.Fatalf("want juicefs duplex only (s3 has a tier without full_duplex), got %v", got)
	}
}

func TestMinUnallocatedBytes(t *testing.T) {
	cfg, err := config.Parse([]byte("tiers:\n  - {id: ssd, rank: 0, mount_point: /a, fs_type: btrfs, min_unallocated_bytes: 100GiB}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Tiers[0]; got.MinUnallocatedBytesParsed != 100<<30 || got.MinUnallocatedPct != 5 {
		t.Fatalf("bytes %d pct %v", got.MinUnallocatedBytesParsed, got.MinUnallocatedPct)
	}
	if _, err := config.Parse([]byte("tiers:\n  - {id: ssd, rank: 0, mount_point: /a, fs_type: btrfs, min_unallocated_bytes: lots}\n")); err == nil ||
		!strings.Contains(err.Error(), "invalid min_unallocated_bytes") {
		t.Fatalf("bad value: %v", err)
	}
}
