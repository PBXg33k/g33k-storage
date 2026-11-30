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

// A wrong cached digest (stale or corrupted state DB) must never cause a deletion.
func TestCleanShadowsIgnoresWrongCachedDigest(t *testing.T) {
	root := t.TempDir()
	cfg := &config.Config{DatabasePath: filepath.Join(root, "state.db")}
	st, err := store.Open(cfg.DatabasePath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var paths []string
	for i, id := range []string{"fast", "slow"} {
		mnt := filepath.Join(root, id)
		p := filepath.Join(mnt, "storage", "a", "f.bin")
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		data := make([]byte, 64*1024)
		data[100] = byte(i + 1) // same size, different content
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatal(err)
		}
		fi, _ := os.Stat(p)
		if err := st.UpsertHash(store.HashRecord{TierID: id, RelPath: "a/f.bin", Size: fi.Size(), MtimeNs: fi.ModTime().UnixNano(), Blake3: "bogus-identical"}); err != nil {
			t.Fatal(err)
		}
		cfg.Tiers = append(cfg.Tiers, config.TierConfig{ID: id, Rank: i, MountPoint: mnt, StorageRoot: filepath.Join(mnt, "storage"), FSType: "ext4"})
		paths = append(paths, p)
	}
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatal(err)
	}
	rep, err := dedup.Run(context.Background(), cfg, st, 1024, true, false)
	if err != nil {
		t.Fatal(err)
	}
	if rep.ShadowRemovedCount != 0 {
		t.Fatalf("deleted on a wrong cached digest: %+v", rep)
	}
	for _, p := range paths {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("file lost: %v", err)
		}
	}
	if _, ok, _ := st.LookupCachedHash("slow", "a/f.bin", 64*1024, 0); ok {
		t.Fatal("bad cached digest kept")
	}
}
