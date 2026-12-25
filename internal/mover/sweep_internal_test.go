package mover

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/planner"
)

func TestSweepStaleTempFilesUsesThePlan(t *testing.T) {
	root := t.TempDir()
	old := time.Now().Add(-2 * time.Hour)
	mk := func(rel string, mtime time.Time) string {
		p := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("partial"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, mtime, mtime); err != nil {
			t.Fatal(err)
		}
		return p
	}
	stale := mk("a/storage/x/.g33k-tmp-1-1", old)
	fresh := mk("a/storage/.g33k-tmp-1-2", time.Now())
	rewritten := mk("a/storage/.g33k-tmp-1-3", time.Now()) // the plan saw it old; a move has written it since
	unlisted := mk("a/storage/.g33k-tmp-1-4", old)         // not in the plan: not touched
	excluded := mk("b/storage/.g33k-tmp-1-5", old)
	readOnly := mk("c/storage/.g33k-tmp-1-6", old)
	notTemp := mk("a/storage/keep.bin", old)

	tier := func(id string, ro bool) config.TierConfig {
		return config.TierConfig{ID: id, MountPoint: filepath.Join(root, id), StorageRoot: filepath.Join(root, id, "storage"),
			FSType: "btrfs", ReadOnly: ro}
	}
	tf := func(p string) planner.TempFile { return planner.TempFile{Path: p, MtimeSec: old.Unix()} }
	plan := &planner.Plan{Tiers: []planner.TierSnapshot{
		{Tier: tier("a", false), TempFiles: []planner.TempFile{tf(stale), tf(fresh), tf(rewritten), tf(notTemp), tf(filepath.Join(root, "a/storage/.g33k-tmp-gone"))}},
		{Tier: tier("b", false), TempFiles: []planner.TempFile{tf(excluded)}},
		{Tier: tier("c", true), TempFiles: []planner.TempFile{tf(readOnly)}},
	}}
	sweepStaleTempFiles(plan, map[string]bool{"b": true})

	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Errorf("stale temp file not removed: %v", err)
	}
	for _, p := range []string{fresh, rewritten, unlisted, excluded, readOnly, notTemp} {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("%s removed: %v", p, err)
		}
	}
}
