package main

import (
	"flag"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/events"
	"github.com/PBXg33k/g33k-storage/internal/tierstat"
)

func runEvents(args []string) {
	if len(args) < 1 {
		log.Fatalf("usage: g33k-storage events <usage|unit-result> [flags]")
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
