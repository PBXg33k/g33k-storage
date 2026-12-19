package holds

import (
	"path/filepath"
	"testing"
	"time"
)

func TestSetLoadReleaseAndExpiry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sub", "holds.json")
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)

	if hs, err := Load(path, now); err != nil || len(hs) != 0 {
		t.Fatalf("missing file: got %v, %v", hs, err)
	}
	if err := Set(path, now, []Hold{
		{Tier: "ssdpool", Until: now.Add(2 * time.Hour), Reason: "slow", Since: now},
		{Tier: "t7-pool", Since: now},
	}); err != nil {
		t.Fatal(err)
	}
	hs, err := Load(path, now.Add(time.Hour))
	if err != nil || len(hs) != 2 || hs[0].Tier != "ssdpool" || hs[1].Tier != "t7-pool" {
		t.Fatalf("got %+v, %v", hs, err)
	}

	// ssdpool expired; t7-pool has no expiry.
	later := now.Add(3 * time.Hour)
	hs, _ = Load(path, later)
	if len(hs) != 1 || hs[0].Tier != "t7-pool" {
		t.Fatalf("expected only t7-pool after expiry, got %+v", hs)
	}

	// Re-setting replaces, not duplicates.
	if err := Set(path, later, []Hold{{Tier: "t7-pool", Until: later.Add(time.Hour), Since: later}}); err != nil {
		t.Fatal(err)
	}
	hs, _ = Load(path, later)
	if len(hs) != 1 || hs[0].Until.IsZero() {
		t.Fatalf("expected replaced t7-pool hold, got %+v", hs)
	}

	rel, err := Release(path, later, nil)
	if err != nil || len(rel) != 1 || rel[0] != "t7-pool" {
		t.Fatalf("release all: %v, %v", rel, err)
	}
	if hs, _ := Load(path, later); len(hs) != 0 {
		t.Fatalf("expected no holds, got %+v", hs)
	}
}
