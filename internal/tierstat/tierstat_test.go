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
	for i, id := range []string{"hang", "ok", "full", "ro", "unmounted", "missing", "lowalloc", "slack"} {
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
		}
		return u, nil
	}, 100*time.Millisecond)
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("took %s", d)
	}
	want := []string{"TIMEOUT", "OK", "ABOVE_HIGH_WM", "DEGRADED_RO", "UNMOUNTED", "MISSING", "LOW_UNALLOCATED", "RESIZE_SLACK_AVAILABLE"}
	for i, w := range want {
		if got[i].State != w || got[i].ID != cfg.Tiers[i].ID {
			t.Errorf("%s: %s, want %s", got[i].ID, got[i].State, w)
		}
	}
	if got[0].Error == "" || got[1].UsedBytes != 50 || got[1].UnallocatedBytes != nil || *got[6].UnallocatedBytes != 1 {
		t.Fatalf("%+v", got)
	}
}
