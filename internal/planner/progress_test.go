package planner_test

import (
	"context"
	"testing"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/events"
	"github.com/PBXg33k/g33k-storage/internal/planner"
	"github.com/PBXg33k/g33k-storage/internal/store"
)

func progressEnv(t *testing.T) *env {
	e := newEnv(t)
	e.tier("t0", 0, tight, "")
	e.tier("t1", 1, roomy, "").WalkConcurrency = 4
	for i, rel := range []string{"a/1.bin", "a/b/2.bin", "a/b/c/3.bin", "d/4.bin", "5.bin"} {
		e.file("t0", rel, 4096, 30+i)
		e.file("t1", "x/"+rel, 4096, 1)
	}
	return e
}

// The counters end where the plan's own counts do, and watching a plan does not change it.
func TestPlanProgressMatchesPlan(t *testing.T) {
	e := progressEnv(t)
	without := e.plan()
	prog := planner.NewProgress()
	e.opts.Progress = prog
	with := e.plan()
	if len(with.Moves) != len(without.Moves) || len(with.Moves) == 0 {
		t.Fatalf("moves with progress %d, without %d", len(with.Moves), len(without.Moves))
	}
	for i := range with.Moves {
		if with.Moves[i].Group.RelPaths[0] != without.Moves[i].Group.RelPaths[0] {
			t.Fatalf("move %d: %v vs %v", i, with.Moves[i].Group.RelPaths, without.Moves[i].Group.RelPaths)
		}
	}
	s := prog.Snapshot()
	if s.Phase != events.PlanDone || len(s.Tiers) != 2 {
		t.Fatalf("snapshot %+v", s)
	}
	for i, tp := range s.Tiers {
		ts := with.Tiers[i]
		if tp.ID != ts.Tier.ID || tp.Phase != events.TierDone || tp.Files != int64(ts.FileCount) || tp.Dirs != ts.DirCount || len(tp.Busy) != 0 {
			t.Fatalf("tier %d: progress %+v, plan files %d dirs %d", i, tp, ts.FileCount, ts.DirCount)
		}
	}
	// t0: storage, a, a/b, a/b/c, d; t1 one more for x.
	if with.Tiers[0].DirCount != 5 || with.Tiers[1].DirCount != 6 || with.Tiers[0].FileCount != 5 {
		t.Fatalf("dirs %d/%d files %d", with.Tiers[0].DirCount, with.Tiers[1].DirCount, with.Tiers[0].FileCount)
	}
	scans := with.TierScans()
	if len(scans) != 2 || scans[1].ID != "t1" || scans[1].Files != 5 || scans[1].Dirs != 6 {
		t.Fatalf("tier scans %+v", scans)
	}
}

func TestPlanProgressWhileScanning(t *testing.T) {
	e := progressEnv(t)
	if err := e.cfg.NormalizeAndValidate(); err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	prog := planner.NewProgress()
	opts := planner.Options{Progress: prog, InspectMount: func(mp, _ string) (btrfs.Usage, error) {
		if mp == e.cfg.Tiers[1].MountPoint {
			<-release
		}
		return e.usage[mp], nil
	}}
	done := make(chan error, 1)
	go func() {
		_, err := planner.BuildPlanWithOptions(context.Background(), e.cfg, nil, opts)
		done <- err
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		s := prog.Snapshot()
		if len(s.Tiers) == 2 && s.Tiers[0].Phase == events.TierDone {
			if s.Phase != events.PlanScanning || s.Tiers[1].Phase != events.TierChecking || s.Tiers[0].Files != 5 {
				t.Fatalf("while t1 is checked: %+v", s)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("t0 never finished: %+v", s)
		}
		time.Sleep(time.Millisecond)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if s := prog.Snapshot(); s.Phase != events.PlanDone || s.Tiers[1].Phase != events.TierDone {
		t.Fatalf("after the plan: %+v", s)
	}
}

func TestPlanScanHistory(t *testing.T) {
	e := newEnv(t)
	e.openStore()
	if got, err := e.st.PlanScans(); err != nil || len(got) != 0 {
		t.Fatalf("empty history: %v %v", got, err)
	}
	at := time.Unix(1_800_000_000, 0)
	for i := range 60 {
		p := store.PlanScan{Finished: at.Add(time.Duration(i) * time.Hour), Kind: "run", PassesMS: int64(i), Tiers: []events.TierScan{{ID: "a", Files: int64(i)}}}
		if i%2 == 1 {
			p.Kind = "projection"
			p.Tiers = append(p.Tiers, events.TierScan{ID: "b", Files: int64(100 + i)})
		}
		if err := e.st.RecordPlanScan(p); err != nil {
			t.Fatal(err)
		}
	}
	scans, err := e.st.PlanScans()
	if err != nil {
		t.Fatal(err)
	}
	if len(scans) != 50 || scans[0].PassesMS != 59 || scans[49].PassesMS != 10 || !scans[0].Finished.Equal(at.Add(59*time.Hour)) {
		t.Fatalf("kept %d, newest %+v, oldest %+v", len(scans), scans[0], scans[len(scans)-1])
	}
	h := planner.HistoryFrom(scans, "run")
	if h.PassesMS != 58 || h.Tiers["a"].Files != 59 || h.Tiers["b"].Files != 159 {
		t.Fatalf("history %+v", h)
	}
}
