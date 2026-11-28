package critical_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/critical"
)

func TestCriticalSyncAcrossLocalPoolsOnly(t *testing.T) {
	root := t.TempDir()
	nvme := filepath.Join(root, "nvme-hot")
	ssd := filepath.Join(root, "sata-ssd")
	iscsi := filepath.Join(root, "nas-iscsi")
	jfs := filepath.Join(root, "s3-archive")
	etcDir := filepath.Join(root, "etc-g33k")

	for _, d := range []string{nvme, ssd, iscsi, jfs, etcDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	juiceConfs := filepath.Join(nvme, "juicefs-confs")
	if err := os.MkdirAll(juiceConfs, 0o700); err != nil {
		t.Fatal(err)
	}
	secretPath := filepath.Join(juiceConfs, "archive.key")
	if err := os.WriteFile(secretPath, []byte("rsa-key-material"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgCopy := filepath.Join(etcDir, "config.yaml")
	if err := os.WriteFile(cfgCopy, []byte("merged_mount: /mnt/storage\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		CriticalSync: config.CriticalSyncConfig{
			Enabled:        true,
			ReplicaDirName: ".critical-replica",
			Sources:        []string{juiceConfs, etcDir},
		},
		Tiers: []config.TierConfig{
			{ID: "nvme-hot", Rank: 0, MountPoint: nvme, FSType: "ext4"},
			{ID: "sata-ssd", Rank: 1, MountPoint: ssd, FSType: "ext4"},
			{ID: "nas-iscsi", Rank: 3, MountPoint: iscsi, FSType: "ext4"},
			{ID: "s3-archive", Rank: 4, MountPoint: jfs, FSType: "juicefs"},
		},
	}
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatal(err)
	}

	sum, err := critical.Sync(cfg, false)
	if err != nil {
		t.Fatal(err)
	}
	// archive.key -> sata-ssd + nas-iscsi (2, skips nvme-hot self and skips juicefs); config.yaml -> nvme-hot + sata-ssd + nas-iscsi (3) = 5 files
	if sum.FilesSynced != 5 {
		t.Fatalf("expected 5 synced files across local pools, got %+v", sum)
	}

	// Verify 0700 permissions on .critical-replica and never written to JuiceFS
	repInfo, err := os.Stat(filepath.Join(ssd, ".critical-replica"))
	if err != nil {
		t.Fatal(err)
	}
	if repInfo.Mode().Perm() != 0o700 {
		t.Fatalf("expected 0700 on .critical-replica, got %o", repInfo.Mode().Perm())
	}
	if _, err := os.Stat(filepath.Join(jfs, ".critical-replica")); !os.IsNotExist(err) {
		t.Fatalf("expected JuiceFS skipped for critical key replication")
	}

	// Second run with no changes must copy 0 files (idempotent)
	sum2, err := critical.Sync(cfg, false)
	if err != nil {
		t.Fatal(err)
	}
	if sum2.FilesSynced != 0 {
		t.Fatalf("expected idempotent 2nd sync (0 files), got %+v", sum2)
	}

	// Unmounted tier guard: if nas-iscsi has require_mount_point=true while sharing parent st_dev,
	// critical.Sync MUST NOT create .critical-replica inside the unmounted mountpoint folder!
	unmountedISCSI := filepath.Join(root, "unmounted-iscsi")
	if err := os.MkdirAll(unmountedISCSI, 0o755); err != nil {
		t.Fatal(err)
	}
	reqTrue := true
	cfg.Tiers[2] = config.TierConfig{
		ID:                "nas-iscsi",
		Rank:              3,
		MountPoint:        unmountedISCSI,
		FSType:            "btrfs",
		RequireMountPoint: &reqTrue,
	}
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatal(err)
	}
	if _, err := critical.Sync(cfg, false); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(unmountedISCSI, ".critical-replica")); !os.IsNotExist(err) {
		t.Fatalf("expected unmounted tier %s NOT to receive .critical-replica writes!", unmountedISCSI)
	}
}
