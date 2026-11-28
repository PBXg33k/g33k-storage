package dedup_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/dedup"
	"github.com/PBXg33k/g33k-storage/internal/store"
)

func TestCrossTierShadowClean(t *testing.T) {
	root := t.TempDir()
	t0 := filepath.Join(root, "nvme-hot")
	t2 := filepath.Join(root, "usb-ssd")
	_ = os.MkdirAll(filepath.Join(t0, "storage/media/movies"), 0o755)
	_ = os.MkdirAll(filepath.Join(t2, "storage/media/movies"), 0o755)

	data := make([]byte, 128*1024)
	for i := range data {
		data[i] = byte(i % 253)
	}
	p0 := filepath.Join(t0, "storage/media/movies/dup.mkv")
	p2 := filepath.Join(t2, "storage/media/movies/dup.mkv")
	if err := os.WriteFile(p0, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p2, data, 0o644); err != nil {
		t.Fatal(err)
	}

	st, err := store.Open(filepath.Join(root, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	cfg := &config.Config{
		DatabasePath: filepath.Join(root, "state.db"),
		Tiers: []config.TierConfig{
			{ID: "nvme-hot", Rank: 0, MountPoint: t0, StorageRoot: filepath.Join(t0, "storage"), FSType: "ext4"},
			{ID: "usb-ssd", Rank: 2, MountPoint: t2, StorageRoot: filepath.Join(t2, "storage"), FSType: "ext4"},
		},
	}
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatal(err)
	}

	rep, err := dedup.Run(context.Background(), cfg, st, 1024, true, false)
	if err != nil {
		t.Fatal(err)
	}
	if rep.ShadowRemovedCount != 1 {
		t.Fatalf("expected 1 shadowed duplicate removed, got %+v", rep)
	}
	if _, err := os.Stat(p0); err != nil {
		t.Fatalf("expected primary Tier-0 copy preserved: %v", err)
	}
	if _, err := os.Stat(p2); !os.IsNotExist(err) {
		t.Fatalf("expected slower shadowed copy on Tier-2 removed")
	}
}
