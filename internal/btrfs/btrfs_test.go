package btrfs_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/PBXg33k/g33k-storage/internal/btrfs"
)

func TestIsMountPointAndInspectTierMount(t *testing.T) {
	// Root `/` is always a mountpoint
	ok, err := btrfs.IsMountPoint("/")
	if err != nil {
		t.Fatalf("IsMountPoint(/): %v", err)
	}
	if !ok {
		t.Fatalf("expected / to be recognized as a mountpoint")
	}

	// An ordinary subdirectory inside TempDir shares st_dev with its parent -> NOT a mountpoint
	plainDir := filepath.Join(t.TempDir(), "unmounted-iscsi-tier")
	if err := os.MkdirAll(plainDir, 0o755); err != nil {
		t.Fatal(err)
	}
	ok, err = btrfs.IsMountPoint(plainDir)
	if err != nil {
		t.Fatalf("IsMountPoint(plainDir): %v", err)
	}
	if ok {
		t.Fatalf("expected plain subdirectory %s NOT to be reported as a mountpoint", plainDir)
	}

	if err := btrfs.VerifyMountPoint(plainDir); !errors.Is(err, btrfs.ErrNotMountPoint) {
		t.Fatalf("expected ErrNotMountPoint, got %v", err)
	}

	// InspectTierMount with requireMountPoint=true must reject the unmounted folder
	if _, err := btrfs.InspectTierMount(plainDir, "btrfs", true); !errors.Is(err, btrfs.ErrNotMountPoint) {
		t.Fatalf("expected InspectTierMount(..., true) to fail with ErrNotMountPoint, got %v", err)
	}

	// InspectTierMount with requireMountPoint=false remains usable for local temp-dir unit tests
	u, err := btrfs.InspectTierMount(plainDir, "ext4", false)
	if err != nil || u.TotalBytes == 0 {
		t.Fatalf("expected InspectTierMount(..., false) to return statfs usage, got u=%+v err=%v", u, err)
	}
}
