package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/events"
	"github.com/PBXg33k/g33k-storage/internal/planner"
	"github.com/PBXg33k/g33k-storage/internal/store"
)

// slowDirAfter flags a directory that one worker has been reading this long: a hung NFS readdir, or a
// directory with a very large number of files.
const slowDirAfter = time.Minute

// slowDirsLogged caps the slow-directory lines of one report; SIGUSR2 lists them all.
const slowDirsLogged = 3

// planWatch reports a plan in progress: a journal line every mover.progress_interval, a plan_progress event
// when it has an emitter, and everything, worker directories included, on SIGUSR2.
type planWatch struct {
	label string // log prefix: plan or projection
	kind  string // run or projection, for the scan history

	mu       sync.Mutex
	interval time.Duration
	em       *events.Emitter
	st       *store.Store      // where the scan history is kept; nil keeps none
	record   bool              // whether this plan's scans are recorded
	prog     *planner.Progress // nil when not planning
	est      *planner.Estimator
	logged   map[string]bool // tiers whose end is logged
}

func newPlanWatch(label, kind string) *planWatch {
	return &planWatch{label: label, kind: kind}
}

// setup sets where the reports go, before start. record keeps this plan's scan times in st.
func (w *planWatch) setup(cfg *config.Config, st *store.Store, em *events.Emitter, record bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.interval, w.st, w.em, w.record = cfg.Mover.ProgressIntervalParsed, st, em, record
}

// listenUSR2 dumps the progress on every SIGUSR2 until the process ends. Handling the signal for the whole
// process keeps its default action, which is to end the process, from ever applying.
func (w *planWatch) listenUSR2() {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGUSR2)
	go func() {
		for range ch {
			w.dump()
		}
	}()
}

// start begins a plan and returns its Progress. Call finish with the plan, or nil if planning failed.
func (w *planWatch) start() *planner.Progress {
	hist := planner.ScanHistory{}
	if w.st != nil {
		if scans, err := w.st.PlanScans(); err != nil {
			log.Printf("[%s] note: no scan history for the estimate: %v", w.label, err)
		} else {
			hist = planner.HistoryFrom(scans, w.kind)
		}
	}
	p := planner.NewProgress()
	w.mu.Lock()
	w.prog, w.est, w.logged = p, planner.NewEstimator(hist), map[string]bool{}
	w.mu.Unlock()
	if w.interval > 0 {
		go w.tick(p)
	}
	return p
}

func (w *planWatch) tick(p *planner.Progress) {
	t := time.NewTicker(w.interval)
	defer t.Stop()
	for range t.C {
		w.mu.Lock()
		if w.prog != p {
			w.mu.Unlock()
			return
		}
		s := p.Snapshot()
		w.est.Update(s, time.Now())
		for _, l := range w.lines(s, false) {
			log.Print(l)
		}
		w.mu.Unlock()
		w.em.Emit(s)
	}
}

func (w *planWatch) dump() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.prog == nil {
		log.Printf("[%s] SIGUSR2: not planning", w.label)
		return
	}
	s := w.prog.Snapshot()
	w.est.Update(s, time.Now())
	log.Printf("[%s] SIGUSR2: progress", w.label)
	for _, l := range w.lines(s, true) {
		log.Print(l)
	}
}

// finish ends the plan: it logs what each tier's scan took and records the scans for the next estimate.
func (w *planWatch) finish(plan *planner.Plan) {
	w.mu.Lock()
	logged := w.logged
	w.prog, w.est = nil, nil
	w.mu.Unlock()
	if plan == nil {
		return
	}
	for _, s := range plan.Tiers {
		if s.FilteredOut || logged[s.Tier.ID] {
			continue
		}
		if s.Missing {
			log.Printf("[%s] %s: not scanned (unavailable)", w.label, s.Tier.ID)
			continue
		}
		log.Printf("[%s] %s scanned: %s files, %s dirs in %s (walk %s, grouping %s)", w.label, s.Tier.ID,
			si(int64(s.FileCount)), si(s.DirCount), fmtDur(s.ScanMS+s.GroupMS), fmtDur(s.ScanMS), fmtDur(s.GroupMS))
	}
	log.Printf("[%s] scans took %s, planning passes %s", w.label, fmtDur(plan.ScanMS), fmtDur(plan.PassesMS))
	if !w.record || w.st == nil {
		return
	}
	if err := w.st.RecordPlanScan(store.PlanScan{Finished: time.Now(), Kind: w.kind, PassesMS: plan.PassesMS, Tiers: plan.TierScans()}); err != nil {
		log.Printf("[%s] WARNING: cannot record the scan times for the next estimate: %v", w.label, err)
	}
}

// lines formats s for the journal. all adds every busy worker. Called with w.mu held.
func (w *planWatch) lines(s *events.PlanProgress, all bool) []string {
	pre := "[" + w.label + "] "
	var out []string
	head := fmt.Sprintf("%s%s %s", pre, fmtDur(s.ElapsedMS), s.Phase)
	switch s.Phase {
	case events.PlanStarting:
		head += ": loading heat data"
	case events.PlanScanning:
		done := 0
		var waiting []string
		for _, t := range s.Tiers {
			if t.Phase == events.TierDone || t.Phase == events.TierMissing {
				done++
			} else {
				waiting = append(waiting, t.ID)
			}
		}
		head += fmt.Sprintf(": %d/%d tiers done", done, len(s.Tiers))
		if len(waiting) > 0 {
			head += ", waiting on " + strings.Join(waiting, ", ")
		}
	case events.PlanPlanning:
		head += " passes for " + fmtDur(s.PhaseMS)
	}
	if s.ETAMS != nil && s.Phase != events.PlanDone {
		head += " · ETA ~" + fmtDur(*s.ETAMS) + " (estimate)"
	}
	out = append(out, head)

	for _, t := range s.Tiers {
		switch t.Phase {
		case events.TierDone, events.TierMissing:
			if !w.logged[t.ID] && !all {
				w.logged[t.ID] = true
				if t.Phase == events.TierMissing {
					out = append(out, fmt.Sprintf("%s%s: not scanned (unavailable)", pre, t.ID))
				} else {
					out = append(out, fmt.Sprintf("%s%s scanned: %s files, %s dirs in %s (walk %s, grouping %s)", pre, t.ID,
						si(t.Files), si(t.Dirs), fmtDur(t.ElapsedMS), fmtDur(t.WalkMS), fmtDur(t.ElapsedMS-t.WalkMS)))
				}
			} else if all {
				out = append(out, fmt.Sprintf("%s%s %s: %s files, %s dirs in %s", pre, t.ID, t.Phase, si(t.Files), si(t.Dirs), fmtDur(t.ElapsedMS)))
			}
			continue
		case events.TierChecking:
			out = append(out, fmt.Sprintf("%s%s checking the mount and usage", pre, t.ID))
			continue
		case events.TierGrouping:
			l := fmt.Sprintf("%s%s grouping %s files (walk took %s)", pre, t.ID, si(t.Files), fmtDur(t.WalkMS))
			if t.ETAMS != nil {
				l += " · ETA ~" + fmtDur(*t.ETAMS)
			}
			out = append(out, l)
			continue
		}
		files := si(t.Files)
		if t.PrevFiles > 0 {
			files += " of ~" + si(t.PrevFiles)
		}
		l := fmt.Sprintf("%s%s scanning %s: %s files, %s dirs", pre, t.ID, fmtDur(t.ElapsedMS), files, si(t.Dirs))
		if t.Workers > 1 {
			l += fmt.Sprintf(", queue %s, %d/%d busy", si(t.Queue), len(t.Busy), t.Workers)
		}
		if t.FilesPerSec > 0 || t.DirsPerSec > 0 {
			l += fmt.Sprintf(", %s files/s, %s dirs/s", si(int64(t.FilesPerSec+0.5)), si(int64(t.DirsPerSec+0.5)))
		}
		switch {
		case t.ETAMS != nil:
			l += " · ETA ~" + fmtDur(*t.ETAMS)
		case t.PrevFiles > 0 && t.Files >= t.PrevFiles:
			l += fmt.Sprintf(" · ETA unknown (+%s files past the previous scan)", si(t.Files-t.PrevFiles))
		case t.PrevFiles == 0:
			l += " · ETA unknown (no previous scan)"
		}
		out = append(out, l)
		slow := 0
		for _, b := range t.Busy {
			if !all && b.ForMS < slowDirAfter.Milliseconds() {
				continue
			}
			slow++
			if !all && slow > slowDirsLogged {
				continue
			}
			tag := "slow dir"
			if all {
				tag = "reading"
			}
			entries := "listing"
			if b.Entries > 0 {
				entries = si(b.Entries) + " entries"
			}
			if b.Done > 0 {
				entries = fmt.Sprintf("%s/%s entries", si(b.Done), si(b.Entries))
			}
			out = append(out, fmt.Sprintf("%s  %s %s %s (%s): %s", pre, t.ID, tag, fmtDur(b.ForMS), entries, string(b.Dir)))
		}
		if !all && slow > slowDirsLogged {
			out = append(out, fmt.Sprintf("%s  %s: %d more slow dirs (SIGUSR2 lists them)", pre, t.ID, slow-slowDirsLogged))
		}
	}
	return out
}

// si formats a count compactly: 950, 92.1k, 4.41M.
func si(n int64) string {
	f := float64(n)
	switch {
	case n < 0:
		return "-" + si(-n)
	case n < 1000:
		return fmt.Sprint(n)
	case n < 1e6:
		return trim(f/1e3) + "k"
	case n < 1e9:
		return trim(f/1e6) + "M"
	}
	return trim(f/1e9) + "G"
}

// trim keeps three significant digits.
func trim(f float64) string {
	switch {
	case f >= 100:
		return fmt.Sprintf("%.0f", f)
	case f >= 10:
		return strings.TrimSuffix(fmt.Sprintf("%.1f", f), ".0")
	}
	return strings.TrimRight(strings.TrimRight(fmt.Sprintf("%.2f", f), "0"), ".")
}

// fmtDur formats milliseconds as 45s, 12m30s or 2h05m.
func fmtDur(ms int64) string {
	s := max(ms, 0) / 1000
	switch {
	case s < 60:
		return fmt.Sprintf("%ds", s)
	case s < 3600:
		return fmt.Sprintf("%dm%02ds", s/60, s%60)
	}
	return fmt.Sprintf("%dh%02dm", s/3600, (s%3600)/60)
}
