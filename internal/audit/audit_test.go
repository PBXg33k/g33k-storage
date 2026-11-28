package audit_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/PBXg33k/g33k-storage/internal/audit"
	"github.com/PBXg33k/g33k-storage/internal/config"
)

func TestAuditPreStageIdenticalAndConflict(t *testing.T) {
	root := t.TempDir()
	t1 := filepath.Join(root, "sata-ssd")
	t2 := filepath.Join(root, "usb-ssd")
	_ = os.MkdirAll(filepath.Join(t1, "media/movies"), 0o755)
	_ = os.MkdirAll(filepath.Join(t2, "media/movies"), 0o755)

	// Identical leftover duplicate across pre-stage pools
	_ = os.WriteFile(filepath.Join(t1, "media/movies/Same.mkv"), []byte("identical-content"), 0o644)
	_ = os.WriteFile(filepath.Join(t2, "media/movies/Same.mkv"), []byte("identical-content"), 0o644)

	// Divergent size conflict across pre-stage pools
	_ = os.WriteFile(filepath.Join(t1, "media/movies/Upgraded.mkv"), []byte("new-1080p-stream-bytes"), 0o644)
	_ = os.WriteFile(filepath.Join(t2, "media/movies/Upgraded.mkv"), []byte("old-720p"), 0o644)

	cfg := &config.Config{
		Tiers: []config.TierConfig{
			{ID: "sata-ssd", Rank: 1, MountPoint: t1, StorageRoot: filepath.Join(t1, "storage"), FSType: "btrfs"},
			{ID: "usb-ssd", Rank: 2, MountPoint: t2, StorageRoot: filepath.Join(t2, "storage"), FSType: "btrfs"},
		},
	}
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatal(err)
	}

	rep, err := audit.ScanCollisions(context.Background(), cfg, audit.Options{
		PreStage:  true,
		HashLocal: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if rep.TotalCollisions != 2 || rep.SameSizeCount != 1 || rep.DiffContentCount != 1 {
		t.Fatalf("unexpected audit report: %+v", rep)
	}
	if rep.Collisions[0].Kind != audit.CollisionDiffSize {
		t.Fatalf("expected conflict sorted first, got %s", rep.Collisions[0].Kind)
	}
	if rep.Collisions[1].Kind != audit.CollisionIdenticalHash {
		t.Fatalf("expected identical BLAKE3 match second, got %s", rep.Collisions[1].Kind)
	}
}

func TestAuditExplicitPrestageMappings(t *testing.T) {
	root := t.TempDir()
	nas := filepath.Join(root, "nas-iscsi")
	s3 := filepath.Join(root, "s3-archive")
	ssd := filepath.Join(root, "sata-ssd")
	f := false

	// s3-archive/legacy-media/documentaries overlaps with nas-iscsi/raw_docs at videos/documentaries/...
	_ = os.MkdirAll(filepath.Join(nas, "raw_docs/nature"), 0o755)
	_ = os.MkdirAll(filepath.Join(s3, "legacy-media/documentaries/nature"), 0o755)
	_ = os.WriteFile(filepath.Join(nas, "raw_docs/nature/Episode01.mp4"), []byte("clip-bytes"), 0o644)
	_ = os.WriteFile(filepath.Join(s3, "legacy-media/documentaries/nature/Episode01.mp4"), []byte("clip-bytes"), 0o644)

	// s3-archive/legacy-media/ebooks maps to ebooks-archive/ (must NOT collide with sata-ssd/ebooks/)
	_ = os.MkdirAll(filepath.Join(ssd, "ebooks/scifi"), 0o755)
	_ = os.MkdirAll(filepath.Join(s3, "legacy-media/ebooks/scifi"), 0o755)
	_ = os.WriteFile(filepath.Join(ssd, "ebooks/scifi/Dune.epub"), []byte("ebook"), 0o644)
	_ = os.WriteFile(filepath.Join(s3, "legacy-media/ebooks/scifi/Dune.epub"), []byte("ebook"), 0o644)

	cfg := &config.Config{
		Tiers: []config.TierConfig{
			{
				ID: "sata-ssd", Rank: 1, MountPoint: ssd, StorageRoot: filepath.Join(ssd, "storage"),
				FSType: "btrfs", RequireMountPoint: &f,
			},
			{
				ID: "nas-iscsi", Rank: 3, MountPoint: nas, StorageRoot: filepath.Join(nas, "storage"),
				FSType: "btrfs", RequireMountPoint: &f,
				PrestageMappings: []config.PrestageMapping{
					{SourceSubdir: "raw_docs", TargetPrefix: "videos/documentaries"},
				},
			},
			{
				ID: "s3-archive", Rank: 4, MountPoint: s3, StorageRoot: filepath.Join(s3, "storage"),
				FSType: "juicefs", RequireMountPoint: &f,
				PrestageMappings: []config.PrestageMapping{
					{SourceSubdir: "legacy-media/documentaries", TargetPrefix: "videos/documentaries"},
					{SourceSubdir: "legacy-media/ebooks", TargetPrefix: "ebooks-archive"},
				},
			},
		},
	}
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatal(err)
	}

	rep, err := audit.ScanCollisions(context.Background(), cfg, audit.Options{PreStage: true})
	if err != nil {
		t.Fatal(err)
	}
	if rep.TotalCollisions != 1 || rep.Collisions[0].RelPath != "videos/documentaries/nature/Episode01.mp4" {
		t.Fatalf("expected only videos/documentaries/nature/Episode01.mp4 collision (ebooks-archive isolated), got: %+v", rep.Collisions)
	}
}
