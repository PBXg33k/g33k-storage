package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/dustin/go-humanize"

	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/events"
	"github.com/PBXg33k/g33k-storage/internal/planner"
	"github.com/PBXg33k/g33k-storage/internal/tierstat"
)

func runEvents(args []string) {
	if len(args) < 1 {
		log.Fatalf("usage: g33k-storage events <usage|projection|unit-result> [flags]")
	}
	fs := flag.NewFlagSet("events "+args[0], flag.ExitOnError)
	switch args[0] {
	case "usage":
		cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
		_ = fs.Parse(args[1:])
		cfg, err := config.Load(*cfgPath)
		if err != nil {
			log.Fatalf("config error: %v", err)
		}
		if cfg.Events.Dir == "" {
			log.Fatalf("events.dir is not configured")
		}
		events.New(cfg.Events.Dir).Emit(&events.TierUsage{Tiers: tierstat.Collect(cfg, tierstat.Inspect, tierstat.DefaultTimeout)})
		if err := events.Prune(cfg.Events.Dir, cfg.Events.RetentionDays, time.Now()); err != nil {
			log.Fatalf("prune events: %v", err)
		}
	case "projection":
		cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
		tfFlags := registerTargetFilterFlags(fs)
		_ = fs.Parse(args[1:])
		cfg, err := config.Load(*cfgPath)
		if err != nil {
			log.Fatalf("config error: %v", err)
		}
		if cfg.Events.Dir == "" {
			log.Fatalf("events.dir is not configured")
		}
		// The same filter as a run, holds included, so the projection shows what the mover would do.
		filter, err := tfFlags.parse(cfg)
		if err != nil {
			log.Fatalf("flag error: %v", err)
		}
		st, err := openStoreReadOptional(cfg)
		if err != nil {
			log.Printf("note: planning without heat (DB unavailable: %v)", err)
		}
		if st != nil {
			defer st.Close()
		}
		// The mover stops this unit when it starts. A stop ends the scan at once and is not a failure.
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		// Progress goes to the journal only: its events would show as a mover run in the statistics.
		watch := newPlanWatch("projection", "projection")
		watch.listenUSR2()
		watch.setup(cfg, st, nil, true)
		start := time.Now()
		plan, err := planner.BuildPlanWithOptions(ctx, cfg, st, planner.Options{Filter: filter, WholeBacklog: true, Progress: watch.start()})
		watch.finish(plan)
		if err != nil && ctx.Err() != nil {
			log.Printf("projection: stopped after %s, nothing recorded", time.Since(start).Round(time.Second))
			return
		}
		if err != nil {
			log.Fatalf("plan error: %v", err)
		}
		ev := projectionEvent(plan, time.Since(start))
		events.New(cfg.Events.Dir).Emit(ev)
		log.Printf("projection: %d move(s), %s, planned in %s", ev.Moves, humanize.IBytes(ev.Bytes), time.Since(start).Round(time.Second))
	case "unit-result":
		// Takes the directory directly: an invalid config is one of the failures to record.
		dir := fs.String("dir", "", "Events directory")
		_ = fs.Parse(args[1:])
		if !filepath.IsAbs(*dir) {
			log.Fatalf("--dir must be an absolute path")
		}
		events.New(*dir).Emit(&events.UnitResult{
			InvocationID:  os.Getenv("INVOCATION_ID"),
			ServiceResult: os.Getenv("SERVICE_RESULT"),
			ExitCode:      os.Getenv("EXIT_CODE"),
			ExitStatus:    os.Getenv("EXIT_STATUS"),
		})
	default:
		log.Fatalf("unknown events subcommand %q", args[0])
	}
}

// projectionEvent sums a whole-backlog plan per tier. Tiers that could not be inspected are left out.
func projectionEvent(plan *planner.Plan, took time.Duration) *events.TierProjection {
	ev := &events.TierProjection{PlanMS: took.Milliseconds(), Moves: len(plan.Moves), Bytes: plan.TotalBytes,
		DegradedTiers: plan.DegradedTiers, Tiers: []events.ProjectedTier{}}
	if plan.Filter != nil {
		ev.Filter = plan.Filter.String()
	}
	idx := map[string]int{}
	for _, s := range plan.Tiers {
		if s.Missing || s.FilteredOut || s.Usage.TotalBytes == 0 {
			continue
		}
		idx[s.Tier.ID] = len(ev.Tiers)
		ev.Tiers = append(ev.Tiers, events.ProjectedTier{ID: s.Tier.ID, Rank: s.Tier.Rank, TotalBytes: s.Usage.TotalBytes,
			UsedBytes: s.Usage.UsedBytes, ProjectedBytes: s.ProjectedUsed})
	}
	for _, m := range plan.Moves {
		sz := uint64(m.Group.Size)
		if i, ok := idx[m.DstTierID]; ok {
			ev.Tiers[i].InBytes += sz
			ev.Tiers[i].MovesIn++
		}
		if i, ok := idx[m.SrcTierID]; ok && !m.RescueReadOnly {
			ev.Tiers[i].OutBytes += sz
			ev.Tiers[i].MovesOut++
		}
	}
	return ev
}
