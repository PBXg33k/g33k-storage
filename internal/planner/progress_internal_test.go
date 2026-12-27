package planner

import (
	"testing"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/events"
)

func TestProgressSnapshotBusyWorkers(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	p := &Progress{now: func() time.Time { return now }}
	tps := p.begin([]config.TierConfig{{ID: "nfs", WalkConcurrency: 3}, {ID: "local", FSType: "btrfs"}})
	p.setPhase(planScanning)
	nfs := tps[0]
	nfs.setPhase(tierScanning, p.nowNs())
	if len(nfs.slots) != 3 || len(tps[1].slots) != 1 {
		t.Fatalf("slots %d/%d", len(nfs.slots), len(tps[1].slots))
	}
	dir := "/mnt/nfs/storage/big"
	now = now.Add(90 * time.Second)
	nfs.slot(2).enter(&dir, p.nowNs())
	nfs.slot(2).entries.Store(80000)
	nfs.slot(2).entriesDone.Store(4096)
	nfs.dirs.Add(10)
	nfs.files.Add(1234)
	nfs.queue.Store(7)
	now = now.Add(30 * time.Second)

	s := p.Snapshot()
	if s.Phase != events.PlanScanning || s.ElapsedMS != 120000 || s.PhaseMS != 120000 {
		t.Fatalf("plan %+v", s)
	}
	got := s.Tiers[0]
	want := events.PlanWorker{Dir: events.Path(dir), ForMS: 30000, Entries: 80000, Done: 4096}
	if got.Phase != events.TierScanning || got.ElapsedMS != 120000 || got.Files != 1234 || got.Dirs != 10 || got.Queue != 7 ||
		got.Workers != 3 || len(got.Busy) != 1 || got.Busy[0] != want {
		t.Fatalf("tier %+v", got)
	}
	if s.Tiers[1].Phase != events.TierChecking || s.Tiers[1].ElapsedMS != 0 {
		t.Fatalf("local %+v", s.Tiers[1])
	}
	nfs.slot(2).leave()
	nfs.setPhase(tierGrouping, p.nowNs())
	now = now.Add(10 * time.Second)
	nfs.setPhase(tierDone, p.nowNs())
	now = now.Add(time.Hour)
	if got := p.Snapshot().Tiers[0]; got.Phase != events.TierDone || got.ElapsedMS != 130000 || got.WalkMS != 120000 || got.Busy != nil {
		t.Fatalf("done %+v", got)
	}
	var nilTP *tierProgress // without a Progress every hook is a no-op
	nilTP.setPhase(tierDone, 0)
	nilTP.slot(0).enter(&dir, 0)
	nilTP.slot(0).leave()
}
