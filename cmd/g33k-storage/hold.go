package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/holds"
)

// parseInterleaved lets flags come before or after positional arguments ('hold ssdpool --for 12h').
func parseInterleaved(fs *flag.FlagSet, args []string) []string {
	var pos []string
	for {
		_ = fs.Parse(args)
		if fs.NArg() == 0 {
			return pos
		}
		pos = append(pos, fs.Arg(0))
		args = fs.Args()[1:]
	}
}

// resolveTierArgs turns tier IDs or ranks (comma-separated allowed) into tier IDs.
func resolveTierArgs(cfg *config.Config, args []string) ([]string, error) {
	var out []string
	seen := map[string]bool{}
	for _, a := range args {
		for _, spec := range strings.Split(a, ",") {
			spec = strings.TrimSpace(spec)
			if spec == "" {
				continue
			}
			var matched []string
			for _, t := range cfg.Tiers {
				if t.ID == spec || fmt.Sprint(t.Rank) == spec {
					matched = append(matched, t.ID)
				}
			}
			if len(matched) == 0 {
				return nil, fmt.Errorf("unknown tier %q", spec)
			}
			for _, id := range matched {
				if !seen[id] {
					seen[id] = true
					out = append(out, id)
				}
			}
		}
	}
	return out, nil
}

// heldTierIDs returns the tiers with an active hold. Holds on tiers no longer in the config are ignored.
func heldTierIDs(cfg *config.Config, now time.Time) ([]string, error) {
	hs, err := holds.Load(cfg.TargetHoldsPath, now)
	if err != nil {
		return nil, fmt.Errorf("target holds: %w", err)
	}
	var ids []string
	for _, h := range hs {
		if tierByID(cfg, h.Tier) == nil {
			log.Printf("WARNING: ignoring hold on unknown tier %q (%s)", h.Tier, cfg.TargetHoldsPath)
			continue
		}
		log.Printf("hold: not moving files into %s (%s)", h.Tier, describeHold(h, now))
		ids = append(ids, h.Tier)
	}
	return ids, nil
}

func describeHold(h holds.Hold, now time.Time) string {
	until := "until released"
	if !h.Until.IsZero() {
		until = fmt.Sprintf("until %s, %s left", h.Until.Local().Format("2006-01-02 15:04"), h.Until.Sub(now).Round(time.Minute))
	}
	if h.Reason != "" {
		return until + ": " + h.Reason
	}
	return until
}

func runHold(args []string) {
	fs := flag.NewFlagSet("hold", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
	dur := fs.Duration("for", 24*time.Hour, "How long the hold lasts (Go duration, e.g. 6h or 72h); 0 = until released")
	reason := fs.String("reason", "", "Why the tier is held (shown in plan/run logs)")
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, `Usage:
  g33k-storage hold TIER[,TIER...] [--for 24h] [--reason TEXT]   stop moves into TIER (ID or rank)
  g33k-storage hold list                                         show active holds
  g33k-storage release TIER[,TIER...] | --all                    lift holds

A held tier is never chosen as a move destination by 'plan' or 'run' (timer runs too); moves fall through
to the next allowed rank. It is still scanned and can still be drained as a source. Use --ignore-holds on
plan/run to bypass for one invocation, or --skip-target-tiers for a one-off without a hold.

Flags:
`)
		fs.PrintDefaults()
	}
	pos := parseInterleaved(fs, args)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}
	now := time.Now()
	if len(pos) == 0 || (len(pos) == 1 && pos[0] == "list") {
		printHolds(cfg, now)
		return
	}
	if *dur < 0 {
		log.Fatalf("--for must be >= 0")
	}
	ids, err := resolveTierArgs(cfg, pos)
	if err != nil {
		log.Fatalf("%v (configured tiers: %s)", err, tierIDList(cfg))
	}
	var add []holds.Hold
	for _, id := range ids {
		if tierByID(cfg, id).ReadOnly {
			log.Fatalf("tier %s is read_only; it never receives moves", id)
		}
		h := holds.Hold{Tier: id, Reason: *reason, Since: now}
		if *dur > 0 {
			h.Until = now.Add(*dur)
		}
		add = append(add, h)
	}
	if err := holds.Set(cfg.TargetHoldsPath, now, add); err != nil {
		log.Fatalf("write %s: %v", cfg.TargetHoldsPath, err)
	}
	for _, h := range add {
		fmt.Printf("held %s (%s)\n", h.Tier, describeHold(h, now))
	}
	fmt.Println("Takes effect at the next plan/run; a run already in progress keeps its plan.")
}

func runRelease(args []string) {
	fs := flag.NewFlagSet("release", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
	all := fs.Bool("all", false, "Release every hold")
	pos := parseInterleaved(fs, args)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}
	if len(pos) == 0 && !*all {
		log.Fatalf("usage: g33k-storage release TIER[,TIER...] | --all")
	}
	var ids []string
	if !*all {
		// Accept IDs not in the config too, so a hold on a removed tier can be cleared.
		if ids, err = resolveTierArgs(cfg, pos); err != nil {
			ids = nil
			for _, a := range pos {
				ids = append(ids, strings.Split(a, ",")...)
			}
		}
	}
	released, err := holds.Release(cfg.TargetHoldsPath, time.Now(), ids)
	if err != nil {
		log.Fatalf("write %s: %v", cfg.TargetHoldsPath, err)
	}
	if len(released) == 0 {
		fmt.Println("no matching holds")
		return
	}
	fmt.Printf("released %s\n", strings.Join(released, ", "))
}

func printHolds(cfg *config.Config, now time.Time) {
	hs, err := holds.Load(cfg.TargetHoldsPath, now)
	if err != nil {
		log.Fatalf("%v", err)
	}
	if len(hs) == 0 {
		fmt.Println("no active holds")
		return
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "TIER\tSINCE\tUNTIL\tREASON")
	for _, h := range hs {
		until := "released"
		if !h.Until.IsZero() {
			until = fmt.Sprintf("%s (%s left)", h.Until.Local().Format("2006-01-02 15:04"), h.Until.Sub(now).Round(time.Minute))
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", h.Tier, h.Since.Local().Format("2006-01-02 15:04"), until, h.Reason)
	}
	tw.Flush()
}

func tierIDList(cfg *config.Config) string {
	var ids []string
	for _, t := range cfg.Tiers {
		ids = append(ids, t.ID)
	}
	return strings.Join(ids, ", ")
}

func tierByID(cfg *config.Config, id string) *config.TierConfig {
	for i := range cfg.Tiers {
		if cfg.Tiers[i].ID == id {
			return &cfg.Tiers[i]
		}
	}
	return nil
}
