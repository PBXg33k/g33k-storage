package planner

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/events"
)

// Progress shows what a plan in progress is doing. Pass it in Options.Progress and read it with Snapshot from
// any goroutine. The scan only updates atomic counters, per directory, so it costs no syscalls and next to no
// time; a nil Progress costs nothing.
type Progress struct {
	now func() time.Time

	mu    sync.Mutex
	start time.Time
	tiers []*tierProgress

	phase      atomic.Int32 // index into planPhases
	phaseStart atomic.Int64 // unix nanoseconds
}

var planPhases = [...]string{events.PlanStarting, events.PlanScanning, events.PlanPlanning, events.PlanDone}

const (
	planStarting int32 = iota
	planScanning
	planPlanning
	planDone
)

var tierPhases = [...]string{events.TierChecking, events.TierScanning, events.TierGrouping, events.TierDone, events.TierMissing}

const (
	tierChecking int32 = iota
	tierScanning
	tierGrouping
	tierDone
	tierMissing
)

func NewProgress() *Progress { return &Progress{now: time.Now} }

type tierProgress struct {
	id      string
	workers int

	phase                     atomic.Int32
	started, walked, grouped  atomic.Int64 // unix nanoseconds
	dirs, files, temps, queue atomic.Int64
	slots                     []workerSlot
}

// workerSlot is the directory one walk worker is reading. Only that worker writes it.
type workerSlot struct {
	dir         atomic.Pointer[string]
	since       atomic.Int64
	entries     atomic.Int64
	entriesDone atomic.Int64
}

// begin starts a plan of the given active tiers.
func (p *Progress) begin(active []config.TierConfig) []*tierProgress {
	if p == nil {
		return make([]*tierProgress, len(active))
	}
	tps := make([]*tierProgress, len(active))
	for i, t := range active {
		n := max(t.EffectiveWalkConcurrency(), 1)
		tps[i] = &tierProgress{id: t.ID, workers: n, slots: make([]workerSlot, n)}
	}
	p.mu.Lock()
	p.start = p.now()
	p.tiers = tps
	p.mu.Unlock()
	p.setPhase(planStarting)
	return tps
}

func (p *Progress) setPhase(ph int32) {
	if p == nil {
		return
	}
	p.phaseStart.Store(p.now().UnixNano())
	p.phase.Store(ph)
}

func (p *Progress) nowNs() int64 {
	if p == nil {
		return 0
	}
	return p.now().UnixNano()
}

// The tierProgress methods are no-ops on nil, the case without a Progress.

func (tp *tierProgress) setPhase(ph int32, ns int64) {
	if tp == nil {
		return
	}
	switch ph {
	case tierScanning:
		tp.started.Store(ns)
	case tierGrouping:
		tp.walked.Store(ns)
	case tierDone:
		if tp.walked.Load() == 0 {
			tp.walked.Store(ns)
		}
		tp.grouped.Store(ns)
	}
	tp.phase.Store(ph)
}

func (tp *tierProgress) slot(w int) *workerSlot {
	if tp == nil || w >= len(tp.slots) {
		return nil
	}
	return &tp.slots[w]
}

func (s *workerSlot) enter(dir *string, ns int64) {
	if s == nil {
		return
	}
	s.entries.Store(0)
	s.entriesDone.Store(0)
	s.since.Store(ns)
	s.dir.Store(dir)
}

func (s *workerSlot) leave() {
	if s != nil {
		s.dir.Store(nil)
	}
}

// Snapshot returns the current state. Busy workers are listed in worker order.
func (p *Progress) Snapshot() *events.PlanProgress {
	p.mu.Lock()
	start, tiers := p.start, p.tiers
	p.mu.Unlock()
	now := p.now()
	ns := now.UnixNano()
	out := &events.PlanProgress{Phase: planPhases[p.phase.Load()], Tiers: make([]events.PlanTierProgress, 0, len(tiers))}
	if !start.IsZero() {
		out.ElapsedMS = now.Sub(start).Milliseconds()
		out.PhaseMS = (ns - p.phaseStart.Load()) / 1e6
	}
	for _, tp := range tiers {
		ph := tp.phase.Load()
		t := events.PlanTierProgress{
			ID: tp.id, Phase: tierPhases[ph], Workers: tp.workers,
			Files: tp.files.Load(), Dirs: tp.dirs.Load(), TempFiles: tp.temps.Load(), Queue: tp.queue.Load(),
		}
		if st := tp.started.Load(); st != 0 {
			end := ns
			if ph == tierDone {
				end = tp.grouped.Load()
			}
			t.ElapsedMS = (end - st) / 1e6
		}
		if w := tp.walked.Load(); w != 0 && (ph == tierGrouping || ph == tierDone) {
			t.WalkMS = (w - tp.started.Load()) / 1e6
		}
		if ph == tierScanning {
			for i := range tp.slots {
				s := &tp.slots[i]
				d := s.dir.Load()
				if d == nil {
					continue
				}
				t.Busy = append(t.Busy, events.PlanWorker{
					Dir: events.Path(*d), ForMS: max(ns-s.since.Load(), 0) / 1e6,
					Entries: s.entries.Load(), Done: s.entriesDone.Load(),
				})
			}
		}
		out.Tiers = append(out.Tiers, t)
	}
	return out
}
