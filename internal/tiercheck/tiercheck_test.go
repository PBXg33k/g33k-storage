package tiercheck

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
)

// hangEnv makes a probe child hang, like one waiting on an unreachable NFS server.
const hangEnv = "TIERCHECK_TEST_HANG"

func TestMain(m *testing.M) {
	if os.Getenv(childEnv) == "1" && os.Getenv(hangEnv) == "1" {
		time.Sleep(time.Hour)
	}
	RunChildIfRequested()
	os.Exit(m.Run())
}

func TestParseMountInfo(t *testing.T) {
	const info = `22 1 8:1 / / rw,relatime shared:1 - ext4 /dev/sda1 rw
40 22 0:50 / /mnt/ds1813-hdd rw,noatime shared:30 - nfs4 10.1.4.13:/srv/btrfs-hdd/storage rw,vers=4.2,hard
41 22 0:51 / /mnt/with\040space rw - btrfs /dev/sdb rw
42 22 0:52 / /mnt/stacked rw - ext4 /dev/sdc rw
43 42 0:53 / /mnt/stacked rw - nfs 10.1.4.13:/x rw
`
	for path, want := range map[string]string{
		"/mnt/ds1813-hdd":  "nfs4",
		"/mnt/with space":  "btrfs",
		"/mnt/stacked":     "nfs",
		"/mnt/not-mounted": "",
	} {
		got, err := parseMountInfo(strings.NewReader(info), path)
		if err != nil || got != want {
			t.Errorf("%s: got %q, %v; want %q", path, got, err, want)
		}
	}
}

func nfsTier(t *testing.T, requireMount bool, timeout string) config.TierConfig {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "f"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Parse([]byte("tiers:\n  - {id: nas, rank: 3, mount_point: " + root + ", storage_root: " + root +
		", fs_type: nfs, probe_timeout: " + timeout + ", require_mount_point: " + map[bool]string{true: "true", false: "false"}[requireMount] + "}\n"))
	if err != nil {
		t.Fatal(err)
	}
	tier := cfg.Tiers[0]
	t.Cleanup(func() { Forget(tier) })
	return tier
}

func TestProbe(t *testing.T) {
	tier := nfsTier(t, false, "20s")
	if err := Probe(tier); err != nil {
		t.Fatalf("probe of a working tier: %v", err)
	}

	missing := tier
	missing.StorageRoot = filepath.Join(tier.StorageRoot, "gone")
	if err := Probe(missing); err == nil || errors.Is(err, ErrUnresponsive) {
		t.Fatalf("probe of a missing root: %v", err)
	}

	t.Setenv(hangEnv, "1")
	start := time.Now()
	err := probe(tier.MountPoint, tier.StorageRoot, time.Second)
	if !errors.Is(err, ErrUnresponsive) {
		t.Fatalf("probe of a hanging tier: %v", err)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("probe took %s, timeout is 1s", d)
	}
}

func TestVerifyCachesOnlySuccess(t *testing.T) {
	tier := nfsTier(t, false, "3s")
	if err := Verify(tier); err != nil {
		t.Fatal(err)
	}
	t.Setenv(hangEnv, "1")
	if err := Verify(tier); err != nil {
		t.Fatalf("a recent good probe should be trusted: %v", err)
	}
	Forget(tier)
	if err := Verify(tier); !errors.Is(err, ErrUnresponsive) {
		t.Fatalf("after Forget: %v", err)
	}
	t.Setenv(hangEnv, "")
	if err := Verify(tier); err != nil {
		t.Fatalf("recovered: %v", err)
	}
}

func TestVerifyReadsMountTable(t *testing.T) {
	tier := nfsTier(t, true, "20s")
	table := filepath.Join(t.TempDir(), "mountinfo")
	old := mountInfoPath
	mountInfoPath = table
	t.Cleanup(func() { mountInfoPath = old })

	write := func(s string) {
		if err := os.WriteFile(table, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("22 1 8:1 / / rw - ext4 /dev/sda1 rw\n")
	if err := Verify(tier); !errors.Is(err, btrfs.ErrNotMountPoint) {
		t.Fatalf("unmounted: %v", err)
	}
	write("40 22 0:50 / " + tier.MountPoint + " rw - ext4 /dev/sdb rw\n")
	if err := Verify(tier); err == nil || !strings.Contains(err.Error(), "expected nfs") {
		t.Fatalf("wrong file system: %v", err)
	}
	write("40 22 0:50 / " + tier.MountPoint + " rw - nfs4 10.1.4.13:/x rw\n")
	if err := Verify(tier); err != nil {
		t.Fatalf("mounted: %v", err)
	}
	// A cached probe does not hide an unmount.
	write("22 1 8:1 / / rw - ext4 /dev/sda1 rw\n")
	if err := Verify(tier); !errors.Is(err, btrfs.ErrNotMountPoint) {
		t.Fatalf("unmounted after a good probe: %v", err)
	}
}

func TestVerifyLocalTierNeverProbes(t *testing.T) {
	t.Setenv(hangEnv, "1")
	dir := t.TempDir()
	no := false
	tier := config.TierConfig{ID: "local", MountPoint: dir, StorageRoot: dir, FSType: "btrfs", RequireMountPoint: &no}
	if err := Verify(tier); err != nil {
		t.Fatal(err)
	}
	yes := true
	tier.RequireMountPoint = &yes
	if err := Verify(tier); !errors.Is(err, btrfs.ErrNotMountPoint) {
		t.Fatalf("plain directory: %v", err)
	}
}
