package main

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
)

func TestNormalizeBranches(t *testing.T) {
	for in, want := range map[string]string{
		"/a=RW:/b=NC":        "/a=RW:/b=NC",
		"/a=rw,100G:/b=NC\n": "/a=RW:/b=NC",
		"/a:/b=RO":           "/a=RW:/b=RO",
		"":                   "",
	} {
		if got := normalizeBranches(in); got != want {
			t.Errorf("%q: got %q, want %q", in, got, want)
		}
	}
}

type fakeMergerFS struct {
	branches string
	sets     int
	hang     chan struct{}
}

func (f *fakeMergerFS) control() *branchControl {
	return &branchControl{
		path: "/mnt/storage/.mergerfs",
		get: func(string) (string, error) {
			if f.hang != nil {
				<-f.hang
			}
			return f.branches, nil
		},
		set: func(_, name, value string) error {
			if name == "user.mergerfs.branches" {
				f.branches = value
				f.sets++
			}
			return nil
		},
	}
}

func TestBranchWatcherDropsAndReattaches(t *testing.T) {
	cfg, err := config.Parse([]byte(`merged_mount: /mnt/storage
tiers:
  - {id: hot, rank: 0, mount_point: /mnt/hot, fs_type: btrfs}
  - {id: nas, rank: 3, mount_point: /mnt/nas, fs_type: nfs, mergerfs_mode: NC}
  - {id: iscsi, rank: 3, mount_point: /mnt/iscsi, fs_type: btrfs, optional: true}
`))
	if err != nil {
		t.Fatal(err)
	}
	const all = "/mnt/hot/storage=RW:/mnt/nas/storage=NC:/mnt/iscsi/storage=RW"
	const withoutNAS = "/mnt/hot/storage=RW:/mnt/iscsi/storage=RW"
	fake := &fakeMergerFS{branches: all}
	w := newBranchWatcher(cfg, fake.control(), 3)
	down := map[string]bool{}
	w.check = func(t config.TierConfig) error {
		if down[t.ID] {
			return errors.New("down")
		}
		return nil
	}

	w.tick()
	if fake.sets != 0 {
		t.Fatalf("healthy tiers that match should not be rewritten (sets=%d)", fake.sets)
	}

	down["nas"] = true
	w.tick()
	if fake.branches != withoutNAS {
		t.Fatalf("after failure: %q", fake.branches)
	}
	down["nas"] = false
	for i := 1; i < 3; i++ {
		w.tick()
		if fake.branches != withoutNAS {
			t.Fatalf("re-attached after %d good checks", i)
		}
	}
	down["nas"] = true // flaps: the count starts again
	w.tick()
	down["nas"] = false
	w.tick()
	w.tick()
	if fake.branches != withoutNAS {
		t.Fatal("re-attached although the count was reset")
	}
	w.tick()
	if fake.branches != all {
		t.Fatalf("after 3 good checks: %q", fake.branches)
	}

	down["hot"] = true // a required tier is never dropped
	w.tick()
	if fake.branches != all {
		t.Fatalf("required tier failure changed branches: %q", fake.branches)
	}
}

func TestBranchControlTimesOut(t *testing.T) {
	old := xattrTimeout
	xattrTimeout = 300 * time.Millisecond
	t.Cleanup(func() { xattrTimeout = old })
	fake := &fakeMergerFS{branches: "/a=RW", hang: make(chan struct{})}
	ctrl := fake.control()
	start := time.Now()
	if _, err := ctrl.branches(); err == nil {
		t.Fatal("expected a timeout")
	}
	if d := time.Since(start); d < xattrTimeout || d > xattrTimeout+time.Second {
		t.Fatalf("returned after %s", d)
	}
	if _, err := ctrl.branches(); !errors.Is(err, errControlBusy) {
		t.Fatalf("second call while the first hangs: %v", err)
	}
	close(fake.hang)
	time.Sleep(50 * time.Millisecond)
	if v, err := ctrl.branches(); err != nil || v != "/a=RW" {
		t.Fatalf("after recovery: %q, %v", v, err)
	}
}

func TestBranchWatcherHungCheck(t *testing.T) {
	old := checkGrace
	checkGrace = 100 * time.Millisecond
	t.Cleanup(func() { checkGrace = old })
	cfg, err := config.Parse([]byte(`merged_mount: /mnt/storage
tiers:
  - {id: a, rank: 3, mount_point: /mnt/a, fs_type: nfs, mergerfs_mode: NC, probe_timeout: 1s}
  - {id: b, rank: 3, mount_point: /mnt/b, fs_type: nfs, mergerfs_mode: NC, probe_timeout: 1s}
`))
	if err != nil {
		t.Fatal(err)
	}
	fake := &fakeMergerFS{branches: "/mnt/a/storage=NC:/mnt/b/storage=NC"}
	w := newBranchWatcher(cfg, fake.control(), 1)
	release := make(chan struct{})
	var started atomic.Int32
	w.check = func(t config.TierConfig) error {
		if t.ID == "b" {
			started.Add(1)
			<-release
		}
		return nil
	}
	begin := time.Now()
	w.tick()
	if d := time.Since(begin); d > 2*time.Second {
		t.Fatalf("tick took %s", d)
	}
	if fake.branches != "/mnt/a/storage=NC" {
		t.Fatalf("hung tier not dropped: %q", fake.branches)
	}
	w.tick()
	if n := started.Load(); n != 1 {
		t.Fatalf("started %d checks of the hung tier, want 1", n)
	}
	close(release)
	time.Sleep(50 * time.Millisecond)
	w.tick()
	if fake.branches != "/mnt/a/storage=NC:/mnt/b/storage=NC" {
		t.Fatalf("not re-attached: %q", fake.branches)
	}
}

func TestBranchWatcherAttachesLateMountAtOnce(t *testing.T) {
	cfg, err := config.Parse([]byte(`merged_mount: /mnt/storage
tiers:
  - {id: hot, rank: 0, mount_point: /mnt/hot, fs_type: btrfs}
  - {id: s3, rank: 4, mount_point: /mnt/s3, fs_type: juicefs}
`))
	if err != nil {
		t.Fatal(err)
	}
	fake := &fakeMergerFS{branches: "/mnt/hot/storage=RW"}
	w := newBranchWatcher(cfg, fake.control(), 4)
	mounted := false
	w.check = func(t config.TierConfig) error {
		if t.ID == "s3" && !mounted {
			return fmt.Errorf("%s: %w", t.MountPoint, btrfs.ErrNotMountPoint)
		}
		return nil
	}
	w.tick()
	if fake.branches != "/mnt/hot/storage=RW" || fake.sets != 0 {
		t.Fatalf("unmounted tier: %q (sets=%d)", fake.branches, fake.sets)
	}
	mounted = true
	w.tick()
	if fake.branches != "/mnt/hot/storage=RW:/mnt/s3/storage=NC" {
		t.Fatalf("late mount not attached on the first good check: %q", fake.branches)
	}
}
