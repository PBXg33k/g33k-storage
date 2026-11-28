package config_test

import (
	"path/filepath"
	"strings"
	"testing"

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
