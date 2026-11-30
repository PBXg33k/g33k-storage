package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/mover"
	"github.com/PBXg33k/g33k-storage/internal/planner"
	"github.com/PBXg33k/g33k-storage/internal/store"
	"github.com/dustin/go-humanize"
)

// runMover returns the exit code instead of exiting, so every deferred cleanup runs.
//
// SIGUSR1 drains: the current move is completed, no more are started and the run ends normally.
// SIGTERM and SIGINT abort the current copy, also while draining.
func runMover(args []string) int {
	usr1 := make(chan os.Signal, 1)
	signal.Notify(usr1, syscall.SIGUSR1)
	defer signal.Stop(usr1)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	fs := flag.NewFlagSet("run", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
	dryRun := fs.Bool("dry-run", false, "Log moves without modifying filesystem")
	maxBytes := fs.String("max-bytes", "", "Override mover.max_bytes_per_run (e.g. 200GiB)")
	drainMarker := fs.String("drain-marker", "", "File to create when a drain (SIGUSR1) is requested, so a service can skip its post-run steps")
	tfFlags := registerTargetFilterFlags(fs)
	_ = fs.Parse(args)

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

	code, err := moveOnce(ctx, *cfgPath, *maxBytes, tfFlags, mover.Options{DryRun: *dryRun, Drain: drain})
	if err != nil {
		log.Print(err)
	}
	return code
}

func moveOnce(ctx context.Context, cfgPath, maxBytes string, tfFlags *targetFilterFlags, opts mover.Options) (int, error) {
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return 1, fmt.Errorf("config error: %w", err)
	}
	if maxBytes != "" {
		cfg.Mover.MaxBytesPerRun = maxBytes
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
	plan, err := planner.BuildPlanWithOptions(cfg, st, planner.Options{Filter: filter})
	if err != nil {
		return 1, fmt.Errorf("plan error: %w", err)
	}
	if len(plan.DegradedTiers) > 0 {
		log.Printf("WARNING: degraded read-only tier(s) detected [%s] — routing waterfall around degraded tier(s)",
			strings.Join(plan.DegradedTiers, ", "))
	}
	for _, l := range minFileSizeLines(plan) {
		log.Print(l)
	}
	sum, err := mover.ExecuteWithOptions(ctx, cfg, st, plan, opts)
	if err != nil {
		if sum != nil && errors.Is(err, context.Canceled) {
			log.Printf("stopped: %s", summaryLine(sum))
		}
		return 1, fmt.Errorf("mover failed: %w", err)
	}
	if sum.Drained {
		log.Printf("drained: %d planned move(s) not started", len(plan.Moves)-sum.Attempted)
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

func summaryLine(sum *mover.Summary) string {
	return fmt.Sprintf("attempted=%d succeeded=%d skipped_open=%d failed=%d moved=%s",
		sum.Attempted, sum.Succeeded, sum.SkippedOpen, sum.Failed, humanize.IBytes(sum.BytesMoved))
}
