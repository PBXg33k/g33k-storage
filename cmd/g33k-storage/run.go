package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/events"
	"github.com/PBXg33k/g33k-storage/internal/mover"
	"github.com/PBXg33k/g33k-storage/internal/planner"
	"github.com/PBXg33k/g33k-storage/internal/store"
	"github.com/dustin/go-humanize"
)

// runMover returns the exit code instead of exiting, so every deferred cleanup runs.
//
// SIGUSR1 drains: the current move is completed, no more are started and the run ends normally.
// mover.max_run_duration ends the run the same way, but leaves no drain marker: the post-run steps still run.
// SIGTERM and SIGINT abort the current copy, also while draining, and stop planning.
// SIGUSR2 logs the planning progress, worker directories included.
func runMover(args []string) int {
	watch := newPlanWatch("plan", "run")
	watch.listenUSR2()
	usr1 := make(chan os.Signal, 1)
	signal.Notify(usr1, syscall.SIGUSR1)
	defer signal.Stop(usr1)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	fs := flag.NewFlagSet("run", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
	dryRun := fs.Bool("dry-run", false, "Log moves without modifying filesystem")
	maxBytes := fs.String("max-bytes", "", "Override mover.max_bytes_per_run (e.g. 200GiB)")
	concurrency := fs.Int("concurrency", 0, "Override mover.max_concurrent_moves (0 = auto io_group concurrency, 1 = sequential)")
	drainMarker := fs.String("drain-marker", "", "File to create when a drain (SIGUSR1) is requested, so a service can skip its post-run steps")
	tfFlags := registerTargetFilterFlags(fs)
	_ = fs.Parse(args)
	var concurrencyOverride *int
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "concurrency" {
			v := *concurrency
			concurrencyOverride = &v
		}
	})

	drain := make(chan struct{})
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-usr1:
		case <-done:
			return
		}
		log.Printf("SIGUSR1: finishing the current move, then stopping")
		if *drainMarker != "" {
			if err := os.WriteFile(*drainMarker, nil, 0o644); err != nil {
				log.Printf("WARNING: drain marker: %v", err)
			}
		}
		close(drain)
	}()

	r := &moverRun{opts: mover.Options{DryRun: *dryRun, Drain: drain}, started: time.Now(), watch: watch}
	code, err := r.moveOnce(ctx, *cfgPath, *maxBytes, concurrencyOverride, tfFlags)
	if err != nil {
		log.Print(err)
	}
	r.end(code, err)
	return code
}

type moverRun struct {
	opts    mover.Options
	started time.Time
	stage   string
	sum     *mover.Summary
	planned int // moves in the plan
	watch   *planWatch
}

func (r *moverRun) moveOnce(ctx context.Context, cfgPath, maxBytes string, concurrencyOverride *int, tfFlags *targetFilterFlags) (int, error) {
	opts := &r.opts
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return 1, fmt.Errorf("config error: %w", err)
	}
	if maxBytes != "" || concurrencyOverride != nil {
		if maxBytes != "" {
			cfg.Mover.MaxBytesPerRun = maxBytes
		}
		if concurrencyOverride != nil {
			cfg.Mover.MaxConcurrentMoves = *concurrencyOverride
		}
		if err := cfg.NormalizeAndValidate(); err != nil {
			return 1, fmt.Errorf("flag error: %w", err)
		}
	}
	filter, err := tfFlags.parse(cfg)
	if err != nil {
		return 1, fmt.Errorf("flag error: %w", err)
	}
	if !filter.IsZero() {
		activeIDs := filter.ActiveTierIDs(cfg)
		if len(activeIDs) < 2 {
			log.Printf("WARNING: target filter leaves only %d active tier (%s); cross-tier moves require >=2 active tiers (use --target-tiers to restrict only destination tiers)",
				len(activeIDs), strings.Join(activeIDs, ", "))
		}
		log.Printf("target filter active (%s): active_tiers=[%s] allowed_targets=[%s]",
			filter.String(),
			strings.Join(activeIDs, ", "),
			strings.Join(filter.AllowedTargetTierIDs(cfg), ", "),
		)
	}

	if !opts.DryRun {
		opts.Events = events.New(cfg.Events.Dir)
	}
	start := &events.RunStart{PID: os.Getpid(), Trigger: "manual", InvocationID: serviceInvocationID()}
	if !filter.IsZero() {
		start.Filter = filter.String()
	}
	if start.InvocationID != "" {
		start.Trigger = "service"
	}
	opts.Events.Emit(start)

	r.stage = "open_db"
	var st *store.Store
	if opts.DryRun {
		st, _ = openStoreReadOptional(cfg)
	} else {
		st, err = openStore(cfg)
		if err != nil {
			return 1, fmt.Errorf("open state DB %s: %w", cfg.DatabasePath, err)
		}
	}
	if st != nil {
		defer st.Close()
		if err := st.QuickCheck(); err != nil {
			return 1, fmt.Errorf("state DB %s is corrupt, refusing to run (restore a snapshot: see 'g33k-storage db'): %w", cfg.DatabasePath, err)
		}
	}
	r.stage = "plan"
	planStart := time.Now()
	// A dry run changes nothing, the scan history included.
	r.watch.setup(cfg, st, opts.Events, !opts.DryRun)
	prog := r.watch.start()
	plan, err := planner.BuildPlanWithOptions(ctx, cfg, st, planner.Options{Filter: filter, Progress: prog})
	r.watch.finish(plan)
	if err != nil {
		if ctx.Err() != nil {
			log.Printf("stopped while planning, after %s", time.Since(planStart).Round(time.Second))
		}
		return 1, fmt.Errorf("plan error: %w", err)
	}
	r.planned = len(plan.Moves)
	if len(plan.DegradedTiers) > 0 {
		log.Printf("WARNING: degraded read-only tier(s) detected [%s] — routing waterfall around degraded tier(s)",
			strings.Join(plan.DegradedTiers, ", "))
	}
	for _, l := range minFileSizeLines(plan) {
		log.Print(l)
	}
	planned := &events.RunPlanned{
		PlannedMoves: len(plan.Moves), PlannedBytes: plan.TotalBytes,
		PlanMS: time.Since(planStart).Milliseconds(), DegradedTiers: plan.DegradedTiers,
		Scan: plan.TierScans(), PassesMS: plan.PassesMS,
	}
	for _, t := range cfg.Tiers {
		planned.Tiers = append(planned.Tiers, events.TierRank{ID: t.ID, Rank: t.Rank})
	}
	opts.Events.Emit(planned)

	r.stage = "execute"
	opts.MaxDuration = cfg.Mover.MaxRunDurationParsed
	sum, err := mover.ExecuteWithOptions(ctx, cfg, st, plan, *opts)
	r.sum = sum
	if err != nil {
		if sum != nil && errors.Is(err, context.Canceled) {
			log.Printf("stopped: %s", summaryLine(sum))
		}
		return 1, fmt.Errorf("mover failed: %w", err)
	}
	if sum.Drained {
		log.Printf("drained: %d planned move(s) not started", len(plan.Moves)-sum.Attempted)
	} else if sum.TimeCapped {
		log.Printf("time limit: mover.max_run_duration %s reached, %d planned move(s) left for the next run",
			cfg.Mover.MaxRunDurationParsed, len(plan.Moves)-sum.Attempted)
	}
	log.Printf("done: %s", summaryLine(sum))
	if sum.Failed > 0 {
		return 1, nil
	}
	if len(plan.DegradedTiers) > 0 {
		log.Printf("WARNING: exiting with code 3 to surface degraded read-only tier(s): [%s]",
			strings.Join(plan.DegradedTiers, ", "))
		return 3, nil
	}
	return 0, nil
}

func (r *moverRun) end(code int, err error) {
	ev := &events.RunEnd{
		Status: events.StatusOK, Stage: r.stage, ExitCode: code,
		DurationMS: time.Since(r.started).Milliseconds(),
	}
	if s := r.sum; s != nil {
		ev.Attempted, ev.Succeeded, ev.Failed = s.Attempted, s.Succeeded, s.Failed
		ev.SkippedOpen, ev.SkippedOther, ev.BytesMoved = s.SkippedOpen, s.SkippedOther, s.BytesMoved
		ev.SkippedStale = s.SkippedStale
		ev.PeakConcurrency = s.PeakConcurrency
		if s.Failed > 0 {
			ev.Status = events.StatusPartial
		}
		// A backlog left behind matters more to whoever starts the next run than failed moves, which the
		// counters show; a drain was asked for by someone, so it wins over the time limit.
		if s.TimeCapped {
			ev.Status = events.StatusTimeLimit
		}
		if s.Drained {
			ev.Status = events.StatusDrained
		}
		if s.Drained || s.TimeCapped {
			ev.NotStarted = max(r.planned-s.Attempted, 0)
		}
	}
	if err != nil {
		ev.Error = err.Error()
		ev.Status = events.StatusFailed
		if errors.Is(err, context.Canceled) {
			ev.Status = events.StatusCancelled
		}
	}
	r.opts.Events.Emit(ev)
}

// serviceInvocationID returns systemd's invocation ID when this process was started by g33k-mover's
// unit. Shells started by systemd pass the variable on too, hence the PID check.
func serviceInvocationID() string {
	if os.Getenv("SYSTEMD_EXEC_PID") != strconv.Itoa(os.Getpid()) {
		return ""
	}
	return os.Getenv("INVOCATION_ID")
}

func summaryLine(sum *mover.Summary) string {
	base := fmt.Sprintf("attempted=%d succeeded=%d skipped_open=%d failed=%d moved=%s",
		sum.Attempted, sum.Succeeded, sum.SkippedOpen, sum.Failed, humanize.IBytes(sum.BytesMoved))
	if sum.PeakConcurrency > 1 {
		return fmt.Sprintf("%s peak_concurrency=%d", base, sum.PeakConcurrency)
	}
	return base
}
