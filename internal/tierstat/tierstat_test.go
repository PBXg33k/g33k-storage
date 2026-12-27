package tierstat

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
)

func TestCollect(t *testing.T) {
	cfg := &config.Config{}
	for i, id := range []string{"hang", "ok", "full", "ro", "unmounted", "missing", "lowalloc", "slack", "slow", "slowfull"} {
		cfg.Tiers = append(cfg.Tiers, config.TierConfig{ID: id, Rank: i, HighWatermarkPct: 90, MinUnallocatedPct: 5})
	}
	block := make(chan struct{})
	defer close(block)
	start := time.Now()
	got := Collect(cfg, func(tc config.TierConfig) (btrfs.Usage, error) {
		u := btrfs.Usage{TotalBytes: 100, UsedBytes: 50, FreeBytes: 50}
		switch tc.ID {
		case "hang":
			<-block
		case "full":
			u.UsedBytes = 95
		case "ro":
			u.KernelReadOnly = true
			u.UsedBytes = 95
		case "unmounted":
			return u, fmt.Errorf("x: %w", btrfs.ErrNotMountPoint)
		case "missing":
			return u, errors.New("gone")
		case "lowalloc":
			u.HasBtrfsDetail, u.UnallocatedBytes, u.SlackBytes = true, 1, 9
		case "slack":
			u.HasBtrfsDetail, u.UnallocatedBytes, u.SlackBytes = true, 40, 9
		case "slow":
			u.DetailTimedOut = true
		case "slowfull":
			u.DetailTimedOut, u.UsedBytes = true, 95
		}
		return u, nil
	}, 100*time.Millisecond)
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("took %s", d)
	}
	want := []string{"TIMEOUT", "OK", "ABOVE_HIGH_WM", "DEGRADED_RO", "UNMOUNTED", "MISSING", "LOW_UNALLOCATED", "RESIZE_SLACK_AVAILABLE", "SLOW", "ABOVE_HIGH_WM"}
	for i, w := range want {
		if got[i].State != w || got[i].ID != cfg.Tiers[i].ID {
			t.Errorf("%s: %s, want %s", got[i].ID, got[i].State, w)
		}
	}
	if got[0].Error == "" || got[1].UsedBytes != 50 || got[1].UnallocatedBytes != nil || *got[6].UnallocatedBytes != 1 {
		t.Fatalf("%+v", got)
	}
	if got[8].Error != "" || got[8].Note == "" || got[8].UsedBytes != 50 || got[8].AvailableBytes == nil || got[1].Note != "" {
		t.Fatalf("slow tier: %+v", got[8])
	}
}

func TestAvailable(t *testing.T) {
	for _, c := range []struct {
		name  string
		tier  config.TierConfig
		u     btrfs.Usage
		want  uint64
		limit string
	}{
		{"watermark", config.TierConfig{HighWatermarkPct: 90, MinFreeBytesParsed: 50}, btrfs.Usage{TotalBytes: 1000, UsedBytes: 700, FreeBytes: 300}, 200, LimitHighWatermark},
		{"above watermark", config.TierConfig{HighWatermarkPct: 90}, btrfs.Usage{TotalBytes: 1000, UsedBytes: 950, FreeBytes: 50}, 0, LimitHighWatermark},
		{"min free", config.TierConfig{HighWatermarkPct: 95, MinFreeBytesParsed: 200}, btrfs.Usage{TotalBytes: 1000, UsedBytes: 700, FreeBytes: 300}, 100, LimitMinFree},
		{"min free exceeds size", config.TierConfig{HighWatermarkPct: 95, MinFreeBytesParsed: 2000}, btrfs.Usage{TotalBytes: 1000, FreeBytes: 1000}, 0, LimitMinFree},
		{"file system has less", config.TierConfig{HighWatermarkPct: 100}, btrfs.Usage{TotalBytes: 1000, UsedBytes: 700, FreeBytes: 120}, 120, LimitFree},
		{"small files excluded", config.TierConfig{HighWatermarkPct: 90, MinFileSizeParsed: 16}, btrfs.Usage{TotalBytes: 1000, UsedBytes: 700, FreeBytes: 300}, 200, LimitHighWatermark},
		{"smallest file does not fit", config.TierConfig{HighWatermarkPct: 90, MinFileSizeParsed: 300}, btrfs.Usage{TotalBytes: 1000, UsedBytes: 700, FreeBytes: 300}, 0, LimitMinFileSize},
		{"closed and full", config.TierConfig{HighWatermarkPct: 90, MinFileSizeParsed: 5000}, btrfs.Usage{TotalBytes: 1000, UsedBytes: 1000}, 0, LimitMinFileSize},
		{"read-only tier", config.TierConfig{ReadOnly: true}, btrfs.Usage{TotalBytes: 1000, FreeBytes: 1000}, 0, LimitReadOnly},
		{"degraded", config.TierConfig{HighWatermarkPct: 90}, btrfs.Usage{TotalBytes: 1000, FreeBytes: 1000, KernelReadOnly: true}, 0, LimitReadOnly},
	} {
		if got, limit := available(c.tier, c.u); got != c.want || limit != c.limit {
			t.Errorf("%s: %d %s, want %d %s", c.name, got, limit, c.want, c.limit)
		}
	}
	if s := build(config.TierConfig{}, btrfs.Usage{}, errors.New("gone")); s.AvailableBytes != nil {
		t.Error("available reported for a tier that could not be inspected")
	}
}

func TestBuildLowUnallocatedBytes(t *testing.T) {
	const GiB = 1 << 30
	tc := config.TierConfig{ID: "ssd", HighWatermarkPct: 90, MinUnallocatedPct: 5, MinUnallocatedBytesParsed: 100 * GiB}
	u := btrfs.Usage{TotalBytes: 20000 * GiB, UsedBytes: 10000 * GiB, FreeBytes: 10000 * GiB, HasBtrfsDetail: true,
		UnallocatedBytes: 150 * GiB, MetadataProfile: "RAID1C3"}
	// 0.75% unallocated is under the 5% default, but the absolute floor replaces it.
	if s := build(tc, u, nil); s.State != "OK" {
		t.Fatalf("150 GiB over 3 devices unknown: %s", s.State)
	}
	u.DeviceUnallocated = map[string]uint64{"a": 148 * GiB, "b": GiB, "c": GiB}
	if s := build(tc, u, nil); s.State != "OK" {
		t.Fatalf("3 devices with room: %s", s.State)
	}
	u.DeviceUnallocated["c"] = 1 << 20
	if s := build(tc, u, nil); s.State != "LOW_UNALLOCATED" {
		t.Fatalf("2 devices with room: %s", s.State)
	}
}
