package planner

import (
	"time"

	"github.com/PBXg33k/g33k-storage/internal/events"
	"github.com/PBXg33k/g33k-storage/internal/store"
)

// ScanHistory is what earlier complete scans took, the basis of the estimates.
type ScanHistory struct {
	Tiers    map[string]events.TierScan // the latest complete scan of each tier
	PassesMS int64                      // the latest planning passes, 0 if unknown
}

// Estimator adds rates and ETAs to progress snapshots. Feed it every snapshot, in time order; it is not safe
// for concurrent use.
//
// A tier's ETA assumes it holds about as many files as at its previous complete scan, and that the rate of
// the last RateWindow holds. Until a rate is known (MinRateSpan) it is the previous scan's duration less the
// time spent so far. A tier that has grown past its previous count has no ETA.
type Estimator struct {
	hist    ScanHistory
	samples map[string][]rateSample
}

const (
	RateWindow  = 5 * time.Minute
	MinRateSpan = 2 * time.Minute
)

type rateSample struct {
	ns          int64
	files, dirs int64
}

func NewEstimator(h ScanHistory) *Estimator {
	return &Estimator{hist: h, samples: map[string][]rateSample{}}
}

func (e *Estimator) Update(s *events.PlanProgress, now time.Time) {
	ns := now.UnixNano()
	var slowest int64
	known := true
	for i := range s.Tiers {
		t := &s.Tiers[i]
		h, ok := e.hist.Tiers[t.ID]
		if ok {
			t.PrevFiles, t.PrevMS = h.Files, h.ScanMS+h.GroupMS
		}
		var eta *int64
		switch t.Phase {
		case events.TierChecking:
			if ok {
				eta = ptr(h.ScanMS + h.GroupMS)
			}
		case events.TierScanning:
			span := e.sample(t, ns)
			if ok {
				eta = scanETA(t, h, span >= MinRateSpan)
			}
		case events.TierGrouping:
			delete(e.samples, t.ID)
			if ok && h.GroupMS > t.ElapsedMS-t.WalkMS {
				eta = ptr(h.GroupMS - (t.ElapsedMS - t.WalkMS))
			}
		case events.TierDone, events.TierMissing:
			delete(e.samples, t.ID)
			eta = ptr(0)
		}
		t.ETAMS = eta
		if eta == nil {
			known = false
		} else {
			slowest = max(slowest, *eta)
		}
	}
	s.ETAMS = nil
	switch s.Phase {
	case events.PlanScanning:
		if known {
			s.ETAMS = ptr(slowest + e.hist.PassesMS)
		}
	case events.PlanPlanning:
		if e.hist.PassesMS > s.PhaseMS {
			s.ETAMS = ptr(e.hist.PassesMS - s.PhaseMS)
		}
	case events.PlanDone:
		s.ETAMS = ptr(0)
	}
}

// sample records t's counts and sets its rates. It returns the time the rates cover.
func (e *Estimator) sample(t *events.PlanTierProgress, ns int64) time.Duration {
	ss := e.samples[t.ID]
	if len(ss) == 0 {
		// The scan started from zero.
		ss = append(ss, rateSample{ns: ns - t.ElapsedMS*int64(time.Millisecond)})
	}
	ss = append(ss, rateSample{ns: ns, files: t.Files, dirs: t.Dirs})
	// Keep one sample at least RateWindow old as the base, and the ones after it.
	cut := 0
	for cut+1 < len(ss) && ns-ss[cut+1].ns >= int64(RateWindow) {
		cut++
	}
	ss = ss[cut:]
	e.samples[t.ID] = ss
	base := ss[0]
	span := time.Duration(ns - base.ns)
	if span >= MinRateSpan {
		sec := span.Seconds()
		t.FilesPerSec = float64(t.Files-base.files) / sec
		t.DirsPerSec = float64(t.Dirs-base.dirs) / sec
	}
	return span
}

func scanETA(t *events.PlanTierProgress, h events.TierScan, haveRate bool) *int64 {
	if t.Files >= h.Files {
		return nil // past the previous count: no idea how much is left
	}
	if haveRate {
		if t.FilesPerSec <= 0 {
			return nil
		}
		return ptr(int64(float64(h.Files-t.Files)/t.FilesPerSec*1000) + h.GroupMS)
	}
	if h.ScanMS > t.ElapsedMS {
		return ptr(h.ScanMS - t.ElapsedMS + h.GroupMS)
	}
	return nil
}

func ptr(v int64) *int64 { return &v }

// HistoryFrom picks the latest scan of each tier from scans (newest first), and the latest passes of a plan
// of the given kind: a whole-backlog projection plans more than a run.
func HistoryFrom(scans []store.PlanScan, kind string) ScanHistory {
	h := ScanHistory{Tiers: map[string]events.TierScan{}}
	for _, p := range scans {
		for _, t := range p.Tiers {
			if _, seen := h.Tiers[t.ID]; !seen {
				h.Tiers[t.ID] = t
			}
		}
		if h.PassesMS == 0 && p.Kind == kind {
			h.PassesMS = p.PassesMS
		}
	}
	return h
}

// TierScans lists the scans of the tiers this plan read. A tier whose storage root could not be read is left
// out, so it does not count as empty next time.
func (p *Plan) TierScans() []events.TierScan {
	var out []events.TierScan
	for _, s := range p.Tiers {
		if s.Missing || s.FilteredOut || s.DirCount == 0 {
			continue
		}
		out = append(out, events.TierScan{ID: s.Tier.ID, Files: int64(s.FileCount), Dirs: s.DirCount, ScanMS: s.ScanMS, GroupMS: s.GroupMS})
	}
	return out
}
