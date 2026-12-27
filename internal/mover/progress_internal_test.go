package mover

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/planner"
)

func TestRefreshedLiveUsed(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		statUsed, written, removed uint64
		want                       uint64
	}{
		{"nothing in flight", 800, 0, 0, 800},
		{"temp files counted by statfs and by the reservation", 800, 30, 0, 770},
		{"source removed before handling", 800, 0, 50, 850},
		{"both", 800, 30, 50, 820},
		{"written above statfs (statfs lagging)", 20, 30, 0, 0},
	} {
		if got := refreshedLiveUsed(tc.statUsed, tc.written, tc.removed); got != tc.want {
			t.Errorf("%s: got %d, want %d", tc.name, got, tc.want)
		}
	}

	// The invariant: after a refresh in the middle of a move, finishing it leaves liveUsed equal to the usage
	// on disk, as without the refresh.
	const size, written = 100, 40
	diskBefore := uint64(1000)      // destination before the move
	statNow := diskBefore + written // temp file partly written
	live := refreshedLiveUsed(statNow, written, 0)
	inFlightIn := uint64(size)
	if live+inFlightIn != diskBefore+size {
		t.Fatalf("used+reserved = %d, want %d", live+inFlightIn, diskBefore+size)
	}
	live += size // handleResult on success
	if live != diskBefore+size {
		t.Fatalf("liveUsed after the move = %d, want %d", live, diskBefore+size)
	}
}

func TestMoveInodeGroupReportsProgress(t *testing.T) {
	root := t.TempDir()
	no := false
	mk := func(id string, rank int) config.TierConfig {
		mp := filepath.Join(root, id)
		if err := os.MkdirAll(filepath.Join(mp, "storage"), 0o755); err != nil {
			t.Fatal(err)
		}
		return config.TierConfig{ID: id, Rank: rank, MountPoint: mp, StorageRoot: filepath.Join(mp, "storage"),
			FSType: "ext4", RequireMountPoint: &no}
	}
	src, dst := mk("src", 0), mk("dst", 1)
	cfg := &config.Config{Tiers: []config.TierConfig{src, dst}, Mover: config.MoverConfig{VerifyBlake3: true}}
	op := func(rel string, size int) planner.MoveOp {
		p := filepath.Join(src.StorageRoot, rel)
		if err := os.WriteFile(p, []byte(strings.Repeat("x", size)), 0o644); err != nil {
			t.Fatal(err)
		}
		info, err := os.Lstat(p)
		if err != nil {
			t.Fatal(err)
		}
		st := info.Sys().(*syscall.Stat_t)
		return planner.MoveOp{SrcTierID: "src", DstTierID: "dst", Group: planner.InodeGroup{
			Ino: st.Ino, Size: info.Size(), MtimeSec: st.Mtim.Sec, MtimeNsec: st.Mtim.Nsec,
			Mode: uint32(info.Mode().Perm()), RelPaths: []string{rel},
		}}
	}
	noVerify := func(config.TierConfig) error { return nil }
	buf := make([]byte, 16)

	ok := &moveProgress{}
	if _, err := moveInodeGroup(t.Context(), cfg, nil, src, dst, op("a.bin", 100), buf, noVerify, ok); err != nil {
		t.Fatal(err)
	}
	if ok.written.Load() != 100 || !ok.removingSource.Load() {
		t.Fatalf("after a move: written=%d removingSource=%v", ok.written.Load(), ok.removingSource.Load())
	}

	// A move whose source changed since the plan is refused before any copy and reports nothing written.
	bad := op("b.bin", 100)
	bad.Group.MtimeSec--
	failed := &moveProgress{}
	if _, err := moveInodeGroup(t.Context(), cfg, nil, src, dst, bad, buf, noVerify, failed); !isStale(err) {
		t.Fatalf("want a stale source error, got %v", err)
	}
	if failed.written.Load() != 0 || failed.removingSource.Load() {
		t.Fatalf("after a failed move: written=%d removingSource=%v", failed.written.Load(), failed.removingSource.Load())
	}
}
