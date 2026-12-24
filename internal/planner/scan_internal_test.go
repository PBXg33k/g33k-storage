package planner

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/PBXg33k/g33k-storage/internal/config"
)

func TestScanTierRootStopsWhenCancelled(t *testing.T) {
	root := t.TempDir()
	for i := range 50 {
		dir := filepath.Join(root, fmt.Sprintf("d%02d", i%5))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("f%02d.bin", i)), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cfg := &config.Config{}
	tier := config.TierConfig{ID: "t", StorageRoot: root}

	if _, n := scanTierRoot(context.Background(), cfg, tier, nil, nil, idleClock{}, nil, 0); n != 50 {
		t.Fatalf("scanned %d files, want 50", n)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if groups, n := scanTierRoot(ctx, cfg, tier, nil, nil, idleClock{}, nil, 0); n != 0 || len(groups) != 0 {
		t.Fatalf("a cancelled scan walked %d files", n)
	}

}
