package planner

import (
	"testing"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/events"
)

func TestEstimator(t *testing.T) {
	t0 := time.Unix(1_800_000_000, 0)
	e := NewEstimator(ScanHistory{PassesMS: 60_000, Tiers: map[string]events.TierScan{
		"nfs": {ID: "nfs", Files: 1000, ScanMS: 100_000, GroupMS: 10_000},
		"ssd": {ID: "ssd", Files: 50, ScanMS: 1000, GroupMS: 500},
	}})
	snap := func(at time.Duration, files int64, tiers ...events.PlanTierProgress) *events.PlanProgress {
		s := &events.PlanProgress{Phase: events.PlanScanning, ElapsedMS: at.Milliseconds(),
			Tiers: append([]events.PlanTierProgress{{ID: "nfs", Phase: events.TierScanning, ElapsedMS: at.Milliseconds(), Files: files, Dirs: files / 10}}, tiers...)}
		e.Update(s, t0.Add(at))
		return s
	}
	eq := func(what string, got *int64, want int64) {
		t.Helper()
		if got == nil || *got != want {
			t.Fatalf("%s: got %v, want %d", what, got, want)
		}
	}

	// No rate yet: the previous duration less the time so far.
	s := snap(30*time.Second, 300, events.PlanTierProgress{ID: "ssd", Phase: events.TierDone})
	eq("early tier", s.Tiers[0].ETAMS, 100_000-30_000+10_000)
	eq("early plan", s.ETAMS, 80_000+60_000)
	if s.Tiers[0].FilesPerSec != 0 || s.Tiers[0].PrevFiles != 1000 || s.Tiers[0].PrevMS != 110_000 {
		t.Fatalf("early %+v", s.Tiers[0])
	}
	// 900 files in 150 s: 6 files/s, 100 left.
	s = snap(150*time.Second, 900)
	if s.Tiers[0].FilesPerSec != 6 || s.Tiers[0].DirsPerSec != 0.6 {
		t.Fatalf("rate %+v", s.Tiers[0])
	}
	eq("with rate", s.Tiers[0].ETAMS, 100_000/6+10_000)
	// The rate covers the last 5 minutes: from 150 s (900 files) to 600 s (990 files) is 0.2 files/s.
	snap(400*time.Second, 950)
	s = snap(600*time.Second, 990)
	if got := s.Tiers[0].FilesPerSec; got != 0.2 {
		t.Fatalf("windowed rate %v", got)
	}
	eq("windowed", s.Tiers[0].ETAMS, 50_000+10_000)
	// Past the previous count nobody knows; neither does the plan.
	s = snap(700*time.Second, 1001)
	if s.Tiers[0].ETAMS != nil || s.ETAMS != nil {
		t.Fatalf("past previous: %v %v", s.Tiers[0].ETAMS, s.ETAMS)
	}
	// Grouping: the previous grouping less the time so far.
	s = &events.PlanProgress{Phase: events.PlanScanning, Tiers: []events.PlanTierProgress{{ID: "nfs", Phase: events.TierGrouping, ElapsedMS: 104_000, WalkMS: 100_000}}}
	e.Update(s, t0.Add(800*time.Second))
	eq("grouping", s.Tiers[0].ETAMS, 6000)
	// A tier never scanned before.
	s = &events.PlanProgress{Phase: events.PlanScanning, Tiers: []events.PlanTierProgress{{ID: "new", Phase: events.TierScanning, ElapsedMS: 1000}}}
	e.Update(s, t0.Add(900*time.Second))
	if s.Tiers[0].ETAMS != nil || s.ETAMS != nil {
		t.Fatal("no history, still an ETA")
	}
	// The passes.
	s = &events.PlanProgress{Phase: events.PlanPlanning, PhaseMS: 20_000}
	e.Update(s, t0.Add(1000*time.Second))
	eq("passes", s.ETAMS, 40_000)
	s = &events.PlanProgress{Phase: events.PlanPlanning, PhaseMS: 70_000}
	e.Update(s, t0.Add(1100*time.Second))
	if s.ETAMS != nil {
		t.Fatal("passes past the previous, still an ETA")
	}
}
