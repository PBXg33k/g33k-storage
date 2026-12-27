package planner

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/PBXg33k/g33k-storage/internal/config"
)

// buildScanTree makes a tree with names whose bytewise order differs from walk order ("a" vs "a-b" vs "a.txt"),
// hardlinks across directories, skipped directories, hidden, skipped-extension and temp files and a symlink.
func buildScanTree(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	write := func(rel string, size int) {
		p := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, make([]byte, size), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 40 {
		write(fmt.Sprintf("a/sub%02d/f%02d.jpg", i%7, i), i)
		write(fmt.Sprintf("a-b/x%02d/deep/er/f%02d.png", i%3, i), i+1)
	}
	write("a.txt", 3)
	write("a b/c", 4)
	write("Z/upper", 5)
	write(".trash/gone.bin", 1)
	write("x/.beeshome/hash.dat", 1)
	write("x/.Trash-1000/gone.bin", 1)
	write("x/.hidden", 1)
	write("x/skip.part", 1)
	write("x/.g33k-tmp-123-4", 7)
	write("x/y/.g33k-tmp-123-5", 8)
	write(".dotdir/kept.bin", 2) // directories starting with a dot are walked, only dot files are skipped
	if err := os.MkdirAll(filepath.Join(root, "z-link"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(root, "a/sub00/f00.jpg"), filepath.Join(root, "z-link/f00.jpg")); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(root, "a-b/x01/deep/er/f01.png"), filepath.Join(root, "a/sub01/hl.png")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(root, "a"), filepath.Join(root, "link-to-a")); err != nil {
		t.Fatal(err)
	}
	return root
}

func TestScanTierParallelMatchesSequential(t *testing.T) {
	root := buildScanTree(t)
	cfg := &config.Config{}
	skipExt := map[string]bool{".part": true}
	scan := func(n int) scanResult {
		tier := config.TierConfig{ID: "t", StorageRoot: root, WalkConcurrency: n}
		return scanTier(context.Background(), cfg, tier, nil, nil, idleClock{}, skipExt, 0, nil, nil)
	}
	want := scan(1)
	// 80 generated files, a.txt, "a b/c", Z/upper, .dotdir/kept.bin and two hardlinks; skipped dirs, dot files,
	// .part, temp files and the symlink are not counted.
	if want.fileCount != 86 {
		t.Fatalf("sequential scan counted %d files, want 86", want.fileCount)
	}
	if len(want.groups) != 84 {
		t.Fatalf("sequential scan made %d groups, want 84 (two hardlinked pairs)", len(want.groups))
	}
	if len(want.tempFiles) != 2 {
		t.Fatalf("temp files %+v", want.tempFiles)
	}
	for _, n := range []int{2, 4, 32} {
		got := scan(n)
		if got.fileCount != want.fileCount || !reflect.DeepEqual(got.groups, want.groups) || !reflect.DeepEqual(got.tempFiles, want.tempFiles) {
			t.Fatalf("walk_concurrency %d differs from the sequential scan:\n got %d files %v\nwant %d files %v",
				n, got.fileCount, relPaths(got.groups), want.fileCount, relPaths(want.groups))
		}
	}
}

func relPaths(gs []*InodeGroup) [][]string {
	out := make([][]string, len(gs))
	for i, g := range gs {
		out[i] = g.RelPaths
	}
	return out
}

func TestScanTierParallelStopsWhenCancelled(t *testing.T) {
	root := buildScanTree(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	tier := config.TierConfig{ID: "t", StorageRoot: root, WalkConcurrency: 8}
	if r := scanTier(ctx, &config.Config{}, tier, nil, nil, idleClock{}, nil, 0, nil, nil); r.fileCount != 0 || len(r.groups) != 0 {
		t.Fatalf("a cancelled parallel scan walked %d files", r.fileCount)
	}
}

func TestWalkOrderLess(t *testing.T) {
	in := []string{"a.txt", "a/b", "a-b/c", "a b/c", "a", "Z", "a/b/c", "ab"}
	want := []string{"Z", "a", "a/b", "a/b/c", "a b/c", "a-b/c", "a.txt", "ab"}
	got := append([]string(nil), in...)
	for i := range got {
		for j := i + 1; j < len(got); j++ {
			if walkOrderLess(got[j], got[i]) {
				got[i], got[j] = got[j], got[i]
			}
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}
