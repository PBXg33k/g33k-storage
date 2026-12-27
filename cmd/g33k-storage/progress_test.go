package main

import (
	"strings"
	"testing"

	"github.com/PBXg33k/g33k-storage/internal/events"
)

func TestPlanWatchLines(t *testing.T) {
	eta := int64(38 * 60_000)
	s := &events.PlanProgress{Phase: events.PlanScanning, ElapsedMS: 41*60_000 + 12_000, ETAMS: &eta, Tiers: []events.PlanTierProgress{
		{ID: "nvme", Phase: events.TierDone, ElapsedMS: 65_000, WalkMS: 60_000, Files: 120_000, Dirs: 9000},
		{ID: "nfs", Phase: events.TierScanning, ElapsedMS: 41 * 60_000, Files: 1_812_345, Dirs: 92_113, Queue: 3412, Workers: 16,
			PrevFiles: 4_410_000, FilesPerSec: 1104.4, DirsPerSec: 51, ETAMS: &eta, Busy: []events.PlanWorker{
				{Dir: "/mnt/nfs/storage/a", ForMS: 2000},
				{Dir: "/mnt/nfs/storage/big", ForMS: 192_000, Entries: 80_000, Done: 41_000},
			}},
		{ID: "juice", Phase: events.TierScanning, ElapsedMS: 5000, Files: 10, Dirs: 2, Workers: 8},
	}}
	w := newPlanWatch("plan", "run")
	w.logged = map[string]bool{}
	got := strings.Join(w.lines(s, false), "\n")
	want := strings.Join([]string{
		"[plan] 41m12s scanning: 1/3 tiers done, waiting on nfs, juice · ETA ~38m00s (estimate)",
		"[plan] nvme scanned: 120k files, 9k dirs in 1m05s (walk 1m00s, grouping 5s)",
		"[plan] nfs scanning 41m00s: 1.81M of ~4.41M files, 92.1k dirs, queue 3.41k, 2/16 busy, 1.1k files/s, 51 dirs/s · ETA ~38m00s",
		"[plan]   nfs slow dir 3m12s (41k/80k entries): /mnt/nfs/storage/big",
		"[plan] juice scanning 5s: 10 files, 2 dirs, queue 0, 0/8 busy · ETA unknown (no previous scan)",
	}, "\n")
	if got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
	// A finished tier is logged once.
	if again := strings.Join(w.lines(s, false), "\n"); strings.Contains(again, "nvme scanned") {
		t.Fatalf("logged twice:\n%s", again)
	}
	// The dump lists every busy worker.
	if all := strings.Join(w.lines(s, true), "\n"); !strings.Contains(all, "nfs reading 2s (listing): /mnt/nfs/storage/a") {
		t.Fatalf("dump:\n%s", all)
	}
}

func TestFormatHelpers(t *testing.T) {
	for n, want := range map[int64]string{0: "0", 999: "999", 1000: "1k", 1234: "1.23k", 92_113: "92.1k", 4_410_000: "4.41M", 123_456_789: "123M", 2e9: "2G"} {
		if got := si(n); got != want {
			t.Errorf("si(%d) = %s, want %s", n, got, want)
		}
	}
	for ms, want := range map[int64]string{-5: "0s", 59_999: "59s", 60_000: "1m00s", 3_599_000: "59m59s", 7_500_000: "2h05m"} {
		if got := fmtDur(ms); got != want {
			t.Errorf("fmtDur(%d) = %s, want %s", ms, got, want)
		}
	}
}
