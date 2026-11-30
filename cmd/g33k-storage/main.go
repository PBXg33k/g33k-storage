package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/dustin/go-humanize"
	"github.com/PBXg33k/g33k-storage/internal/audit"
	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/critical"
	"github.com/PBXg33k/g33k-storage/internal/dedup"
	"github.com/PBXg33k/g33k-storage/internal/heatd"
	"github.com/PBXg33k/g33k-storage/internal/mover"
	"github.com/PBXg33k/g33k-storage/internal/planner"
	"github.com/PBXg33k/g33k-storage/internal/store"
	"golang.org/x/sys/unix"
)

const defaultConfigPath = "/etc/g33k-storage/config.yaml"

func main() {
	log.SetFlags(log.LstdFlags)
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	cmd := os.Args[1]
	args := os.Args[2:]

	switch cmd {
	case "status":
		runStatus(args)
	case "validate":
		runValidate(args)
	case "match-rule":
		runMatchRule(args)
	case "plan":
		runPlan(args)
	case "run":
		runMover(args)
	case "heatd":
		runHeatd(args)
	case "dedup":
		runDedup(args)
	case "audit-collisions":
		runAuditCollisions(args)
	case "mergerfs":
		runMergerFS(args)
	case "sync-critical":
		runSyncCritical(args)
	case "boost":
		runBoost(args)
	case "bees-guard":
		runBeesGuard(args)
	case "db":
		runDB(args)
	case "-h", "--help", "help":
		printUsage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", cmd)
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Fprintf(os.Stderr, `g33k-storage — Unified Multi-Tier Storage Orchestrator

Usage:
  g33k-storage <command> [flags]

Commands:
  status           Show tier utilization, Btrfs unallocated/slack health, and DB stats
  validate         Strictly parse and validate config.yaml schema, tiers, and rules
  match-rule       Evaluate which tier placement rule and [min..max] rank a relative path matches
  plan             Compute and display promotion/demotion waterfall plan (read-only)
  run              Execute tiering waterfall moves safely (supports --dry-run)
  heatd            Run fanotify (FAN_CLOSE_NOWRITE) read-heat collector daemon
  audit-collisions Read-only scan of relative-path collisions across pools (supports --pre-stage)
  mergerfs         Print /etc/fstab line ('fstab') or live-apply branch modes ('sync') to MergerFS
  sync-critical    Mirror critical configs/keys (0700) across all healthy local Btrfs pools
  dedup            BLAKE3 cross-tier duplicate check + same-tier Btrfs FIDEDUPERANGE
  boost            Manually boost heat score of a relative path to queue promotion
  db               State DB: 'restore', 'snapshot', 'check' or 'init' (tmpfs-backed DB)
  bees-guard       Verify Btrfs unallocated space (> min_unallocated_pct) and gate beesd
`)
}

func runValidate(args []string) {
	fs := flag.NewFlagSet("validate", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
	_ = fs.Parse(args)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config validation failed: %v", err)
	}
	for _, w := range cfg.Warnings() {
		fmt.Fprintf(os.Stderr, "CONFIG WARNING: %s\n", w)
	}
	fmt.Printf("OK: %s valid (%d tiers, %d rules, merged_mount=%s)\n",
		*cfgPath, len(cfg.Tiers), len(cfg.Rules), cfg.MergedMount)
}

func runMatchRule(args []string) {
	fs := flag.NewFlagSet("match-rule", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
	sizeStr := fs.String("size", "10MiB", "Simulated file size (e.g. 2MiB, 10GiB)")
	asJSON := fs.Bool("json", false, "Emit matches as JSON")
	_ = fs.Parse(args)

	if fs.NArg() < 1 {
		log.Fatalf("usage: g33k-storage match-rule [--config ...] [--size 10MiB] <relative-path> [<relative-path>...]")
	}
	sz, err := humanize.ParseBytes(*sizeStr)
	if err != nil {
		log.Fatalf("invalid --size %q: %v", *sizeStr, err)
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}

	type matchResult struct {
		Path    string `json:"path"`
		Size    uint64 `json:"size_bytes"`
		MinRank int    `json:"min_tier_rank"`
		MaxRank int    `json:"max_tier_rank"`
		Rule    string `json:"rule"`
		// Writable tiers inside the rank range that the mover will not place a file of this size on.
		TooSmallFor []string `json:"too_small_for,omitempty"`
	}
	results := make([]matchResult, 0, fs.NArg())
	for _, p := range fs.Args() {
		lo, hi, rule := cfg.AllowedRankRange(p, int64(sz))
		var tooSmallFor []string
		for _, t := range cfg.Tiers {
			if !t.ReadOnly && t.Rank >= lo && t.Rank <= hi && !t.AcceptsFileSize(int64(sz)) {
				tooSmallFor = append(tooSmallFor, t.ID)
			}
		}
		results = append(results, matchResult{
			Path:        p,
			Size:        sz,
			MinRank:     lo,
			MaxRank:     hi,
			Rule:        rule,
			TooSmallFor: tooSmallFor,
		})
	}
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(results)
		return
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "PATH\tSIZE\tRANK RANGE\tMATCHED RULE\tTOO SMALL FOR")
	for _, r := range results {
		tooSmall := "-"
		if len(r.TooSmallFor) > 0 {
			tooSmall = strings.Join(r.TooSmallFor, ",")
		}
		fmt.Fprintf(tw, "%s\t%s\t%d..%d\t%s\t%s\n", r.Path, humanize.IBytes(r.Size), r.MinRank, r.MaxRank, r.Rule, tooSmall)
	}
	_ = tw.Flush()
}

func runStatus(args []string) {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
	_ = fs.Parse(args)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}
	for _, w := range cfg.Warnings() {
		fmt.Fprintf(os.Stderr, "CONFIG WARNING: %s\n", w)
	}

	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "TIER\tRANK\tMFS\tUSED / TOTAL\tUSE%\tWATERMARKS\tMIN FILE\tUNALLOCATED\tSLACK\tSTATUS")
	for _, t := range cfg.Tiers {
		mode := t.MergerFSMode
		minFile := "-"
		if t.MinFileSizeParsed > 0 {
			minFile = humanize.IBytes(uint64(t.MinFileSizeParsed))
			if t.RecallSmallFiles {
				minFile += " (recall)"
			}
		}
		u, err := btrfs.InspectTierMount(t.MountPoint, t.FSType, t.RequiresMountPoint())
		if err != nil {
			label := "MISSING"
			if errors.Is(err, btrfs.ErrNotMountPoint) {
				label = "UNMOUNTED"
			}
			fmt.Fprintf(tw, "%s\t%d\t%s\t-\t-\t-\t%s\t-\t-\t%s (%v)\n", t.ID, t.Rank, mode, minFile, label, err)
			continue
		}
		unalloc := "-"
		slack := "-"
		status := "OK"
		if !t.ReadOnly && u.KernelReadOnly {
			mode = "RO!"
			status = "DEGRADED_RO"
		}
		if u.HasBtrfsDetail {
			unalloc = fmt.Sprintf("%s (%.1f%%)", humanize.IBytes(u.UnallocatedBytes), u.UnallocatedPct())
			if u.SlackBytes > 0 {
				slack = humanize.IBytes(u.SlackBytes)
				if status == "OK" {
					status = "RESIZE_SLACK_AVAILABLE"
				}
			}
			if u.UnallocatedPct() < t.MinUnallocatedPct && status != "DEGRADED_RO" {
				status = "LOW_UNALLOCATED"
			}
		}
		wm := "-"
		if !t.ReadOnly {
			wm = fmt.Sprintf("%.0f%% -> %.0f%%", t.HighWatermarkPct, t.LowWatermarkPct)
			if u.UsedPct() > t.HighWatermarkPct && status == "OK" {
				status = "ABOVE_HIGH_WM"
			}
		}
		fmt.Fprintf(tw, "%s\t%d\t%s\t%s / %s\t%.1f%%\t%s\t%s\t%s\t%s\t%s\n",
			t.ID, t.Rank, mode,
			humanize.IBytes(u.UsedBytes), humanize.IBytes(u.TotalBytes),
			u.UsedPct(), wm, minFile, unalloc, slack, status,
		)
	}
	_ = tw.Flush()

	if _, err := os.Stat(cfg.DatabasePath); err == nil {
		if st, err := openStore(cfg); err == nil {
			defer st.Close()
			hf, hh, hm, serr := st.Stats()
			if serr == nil {
				fmt.Printf("\nState DB (%s): %d tracked hot files | %d BLAKE3 hashes | %d historical moves\n",
					cfg.DatabasePath, hf, hh, hm)
			}
		}
	}
}

func runPlan(args []string) {
	fs := flag.NewFlagSet("plan", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
	asJSON := fs.Bool("json", false, "Emit full plan as JSON")
	limit := fs.Int("limit", 40, "Max move rows to display in table output")
	tfFlags := registerTargetFilterFlags(fs)
	_ = fs.Parse(args)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}
	filter, err := tfFlags.parse(cfg)
	if err != nil {
		log.Fatalf("flag error: %v", err)
	}

	st, err := openStoreReadOptional(cfg)
	if err != nil {
		log.Printf("note: running stateless plan (DB unavailable: %v)", err)
	}
	if st != nil {
		defer st.Close()
	}

	plan, err := planner.BuildPlanWithOptions(cfg, st, planner.Options{Filter: filter})
	if err != nil {
		log.Fatalf("plan error: %v", err)
	}

	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(plan)
		return
	}

	if !filter.IsZero() {
		activeIDs := filter.ActiveTierIDs(cfg)
		if len(activeIDs) < 2 {
			fmt.Fprintf(os.Stderr, "WARNING: target filter leaves only %d active tier (%s); cross-tier moves require >=2 active tiers (use --target-tiers to restrict only destination tiers)\n\n",
				len(activeIDs), strings.Join(activeIDs, ", "))
		}
		fmt.Printf("Filter active (%s): active=[%s] allowed_targets=[%s]\n\n",
			filter.String(),
			strings.Join(activeIDs, ", "),
			strings.Join(filter.AllowedTargetTierIDs(cfg), ", "),
		)
	}

	if len(plan.DegradedTiers) > 0 {
		fmt.Printf("WARNING: degraded kernel read-only tier(s) detected and bypassed: [%s]\n\n",
			strings.Join(plan.DegradedTiers, ", "))
	}

	fmt.Printf("Planned %d move(s) totaling %s:\n\n", len(plan.Moves), humanize.IBytes(plan.TotalBytes))
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "ACTION\tFROM -> TO\tSIZE\tLINKS\tPATH\tREASON")
	shown := len(plan.Moves)
	if *limit > 0 && shown > *limit {
		shown = *limit
	}
	for _, m := range plan.Moves[:shown] {
		fmt.Fprintf(tw, "%s\t%s -> %s\t%s\t%d\t%s\t%s\n",
			m.Kind, m.SrcTierID, m.DstTierID,
			humanize.IBytes(uint64(m.Group.Size)),
			len(m.Group.RelPaths),
			m.Group.RelPaths[0],
			m.Reason,
		)
	}
	_ = tw.Flush()
	if len(plan.Moves) > shown {
		fmt.Printf("... (%d additional moves omitted; pass --limit 0 or --json to inspect all)\n", len(plan.Moves)-shown)
	}

	if lines := minFileSizeLines(plan); len(lines) > 0 {
		fmt.Println("\nMinimum file size:")
		for _, l := range lines {
			fmt.Println("  - " + l)
		}
	}

	if len(plan.Shadows) > 0 {
		fmt.Printf("\nWarning: %d shadowed path(s) exist on multiple tiers simultaneously:\n", len(plan.Shadows))
		maxS := len(plan.Shadows)
		if maxS > 10 {
			maxS = 10
		}
		for _, s := range plan.Shadows[:maxS] {
			fmt.Printf("  - %s (%s) on [%s]\n", s.RelPath, humanize.IBytes(uint64(s.Size)), strings.Join(s.Tiers, ", "))
		}
	}
}

// minFileSizeLines summarises, one line per tier, which files min_file_size kept off that tier in this plan.
func minFileSizeLines(plan *planner.Plan) []string {
	var lines []string
	for _, s := range plan.Tiers {
		m := s.MinFileSize
		if m == nil {
			continue
		}
		lines = append(lines, fmt.Sprintf(
			"tier %s min_file_size=%s: held back %d file(s) (%s), rerouted %d (%s); already on tier below minimum %d (%s), of which recalling %d (%s)",
			s.Tier.ID, humanize.IBytes(uint64(s.Tier.MinFileSizeParsed)),
			m.HeldFiles, humanize.IBytes(m.HeldBytes),
			m.ReroutedFiles, humanize.IBytes(m.ReroutedBytes),
			m.ExistingFiles, humanize.IBytes(m.ExistingBytes),
			m.RecallFiles, humanize.IBytes(m.RecallBytes),
		))
	}
	return lines
}

func runMover(args []string) {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
	dryRun := fs.Bool("dry-run", false, "Log moves without modifying filesystem")
	maxBytes := fs.String("max-bytes", "", "Override mover.max_bytes_per_run (e.g. 200GiB)")
	tfFlags := registerTargetFilterFlags(fs)
	_ = fs.Parse(args)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}
	if *maxBytes != "" {
		cfg.Mover.MaxBytesPerRun = *maxBytes
		if err := cfg.NormalizeAndValidate(); err != nil {
			log.Fatalf("flag error: %v", err)
		}
	}
	filter, err := tfFlags.parse(cfg)
	if err != nil {
		log.Fatalf("flag error: %v", err)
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
	if *dryRun {
		st, _ = openStoreReadOptional(cfg)
	} else {
		st, err = openStore(cfg)
		if err != nil {
			log.Fatalf("open state DB %s: %v", cfg.DatabasePath, err)
		}
	}
	if st != nil {
		defer st.Close()
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if st != nil {
		if err := st.QuickCheck(); err != nil {
			log.Fatalf("state DB %s is corrupt, refusing to run (restore a snapshot: see 'g33k-storage db'): %v", cfg.DatabasePath, err)
		}
	}
	plan, err := planner.BuildPlanWithOptions(cfg, st, planner.Options{Filter: filter})
	if err != nil {
		log.Fatalf("plan error: %v", err)
	}
	if len(plan.DegradedTiers) > 0 {
		log.Printf("WARNING: degraded read-only tier(s) detected [%s] — routing waterfall around degraded tier(s)",
			strings.Join(plan.DegradedTiers, ", "))
	}
	for _, l := range minFileSizeLines(plan) {
		log.Print(l)
	}
	sum, err := mover.Execute(ctx, cfg, st, plan, *dryRun)
	if err != nil {
		log.Fatalf("mover failed: %v", err)
	}
	log.Printf("done: attempted=%d succeeded=%d skipped_open=%d failed=%d moved=%s",
		sum.Attempted, sum.Succeeded, sum.SkippedOpen, sum.Failed, humanize.IBytes(sum.BytesMoved))
	if sum.Failed > 0 {
		os.Exit(1)
	}
	if len(plan.DegradedTiers) > 0 {
		log.Printf("WARNING: exiting with code 3 to surface degraded read-only tier(s): [%s]",
			strings.Join(plan.DegradedTiers, ", "))
		os.Exit(3)
	}
}

func runHeatd(args []string) {
	fs := flag.NewFlagSet("heatd", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
	_ = fs.Parse(args)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}
	if err := heatd.CheckDatabaseNotWatched(cfg); err != nil {
		log.Fatalf("heatd refuses to start: %v", err)
	}
	st, err := openStore(cfg)
	if err != nil {
		log.Fatalf("open state DB %s: %v", cfg.DatabasePath, err)
	}
	defer st.Close()
	if err := st.QuickCheck(); err != nil {
		log.Fatalf("state DB %s is corrupt: %v", cfg.DatabasePath, err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	d := heatd.New(cfg, st)
	if err := d.Run(ctx); err != nil {
		log.Fatalf("heatd exited with error: %v", err)
	}
}

func runDedup(args []string) {
	fs := flag.NewFlagSet("dedup", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
	minSize := fs.String("min-size", "1MiB", "Minimum file size to inspect for duplicates")
	cleanShadows := fs.Bool("clean-shadows", false, "Remove slower-tier copies of BLAKE3-identical shadowed relative paths")
	shadowsOnly := fs.Bool("shadows-only", false, "Only inspect relative paths shadowed across >=2 tiers (fast cross-tier shadow cleanup)")
	includeJuiceFS := fs.Bool("include-juicefs", false, "Include remote S3 JuiceFS tiers in duplicate scan")
	dryRun := fs.Bool("dry-run", false, "Report actions without modifying files")
	_ = fs.Parse(args)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}
	minBytes, err := humanize.ParseBytes(*minSize)
	if err != nil {
		log.Fatalf("invalid --min-size %q: %v", *minSize, err)
	}

	var st *store.Store
	if *dryRun {
		st, _ = openStoreReadOptional(cfg)
	} else {
		st, err = openStore(cfg)
		if err != nil {
			log.Fatalf("open state DB %s: %v", cfg.DatabasePath, err)
		}
	}
	if st != nil {
		defer st.Close()
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rep, err := dedup.RunWithOptions(ctx, cfg, st, dedup.Options{
		MinSize:        int64(minBytes),
		CleanShadows:   *cleanShadows,
		ShadowsOnly:    *shadowsOnly,
		IncludeJuiceFS: *includeJuiceFS,
		DryRun:         *dryRun,
	})
	if err != nil {
		log.Fatalf("dedup failed: %v", err)
	}
	log.Printf("dedup complete: candidates=%d newly_hashed=%d same_tier_fideduperange=%s cross_tier_dup_groups=%d (%s) shadows_removed=%d (%s)",
		rep.CandidateFiles, rep.HashedFiles,
		humanize.IBytes(rep.SameTierExtentSaved),
		rep.CrossTierDupGroups, humanize.IBytes(rep.CrossTierDupBytes),
		rep.ShadowRemovedCount, humanize.IBytes(rep.ShadowRemovedBytes),
	)
}

func runAuditCollisions(args []string) {
	fs := flag.NewFlagSet("audit-collisions", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
	preStage := fs.Bool("pre-stage", true, "Scan pre-cutover top-level pool directories (before phase2 staging)")
	hashLocal := fs.Bool("hash-local", false, "BLAKE3-verify same-size collisions across local Btrfs pools (skips JuiceFS WAN reads)")
	hashAll := fs.Bool("hash-all", false, "BLAKE3-verify all same-size collisions including JuiceFS")
	asJSON := fs.Bool("json", false, "Emit full report as JSON")
	limit := fs.Int("limit", 50, "Max collision entries to print (conflicts are always listed first)")
	_ = fs.Parse(args)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rep, err := audit.ScanCollisions(ctx, cfg, audit.Options{
		PreStage:  *preStage,
		HashLocal: *hashLocal,
		HashAll:   *hashAll,
	})
	if err != nil {
		log.Fatalf("audit-collisions failed: %v", err)
	}

	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(rep)
		return
	}

	fmt.Printf("=== Pre-Merge Collision Audit ===\n")
	fmt.Printf("Total files scanned : %d\n", rep.TotalFilesScanned)
	fmt.Printf("Total path overlaps : %d\n", rep.TotalCollisions)
	fmt.Printf("  - Same-size / identical duplicates : %d (reclaimable: %s)\n",
		rep.SameSizeCount, humanize.IBytes(rep.ReclaimableBytes))
	fmt.Printf("  - Divergent size/content CONFLICTS : %d\n\n", rep.DiffContentCount)

	if len(rep.ByDirectoryTop) > 0 {
		fmt.Println("Collisions by top-level folder:")
		for k, v := range rep.ByDirectoryTop {
			fmt.Printf("  %-20s %d\n", k+"/", v)
		}
		fmt.Println()
	}

	shown := len(rep.Collisions)
	if *limit > 0 && shown > *limit {
		shown = *limit
	}
	for _, c := range rep.Collisions[:shown] {
		fmt.Printf("[%s] %s\n", c.Kind, c.RelPath)
		for _, cp := range c.Copies {
			hashNote := ""
			if cp.Blake3 != "" {
				hashNote = " blake3=" + cp.Blake3[:12]
			}
			fmt.Printf("    tier=%-15s size=%-10s mtime=%s%s (%s)\n",
				cp.TierID,
				humanize.IBytes(uint64(cp.Size)),
				cp.ModTime.Format("2006-01-02 15:04"),
				hashNote,
				cp.AbsPath,
			)
		}
	}
	if len(rep.Collisions) > shown {
		fmt.Printf("\n... (%d more collisions omitted; pass --limit 0 or --json to view all)\n", len(rep.Collisions)-shown)
	}
}

func runMergerFS(args []string) {
	sub := "fstab"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		sub = args[0]
		args = args[1:]
	}
	fs := flag.NewFlagSet("mergerfs", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
	_ = fs.Parse(args)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}
	for _, w := range cfg.Warnings() {
		log.Printf("WARNING: %s", w)
	}

	switch sub {
	case "fstab":
		fmt.Println(cfg.MergerFSFstabLine())
	case "sync":
		ctrl := cfg.MergedMount + "/.mergerfs"
		spec, skipped, err := cfg.ActiveMergerFSBranchSpec(func(t config.TierConfig) error {
			return btrfs.VerifyMountPoint(t.MountPoint)
		})
		if err != nil {
			log.Fatalf("mergerfs sync aborted: %v", err)
		}
		if len(skipped) > 0 {
			log.Printf("WARNING: omitting unmounted optional tier(s) from MergerFS branches: [%s]", strings.Join(skipped, ", "))
		}
		if err := unix.Setxattr(ctrl, "user.mergerfs.branches", []byte(spec), 0); err != nil {
			log.Fatalf("failed to live-update %s (is MergerFS mounted at %s and running as root?): %v", ctrl, cfg.MergedMount, err)
		}
		// Ensure first-found getattr and cached statfs are active so local file stats don't fan out to WAN JuiceFS tiers
		_ = unix.Setxattr(ctrl, "user.mergerfs.func.getattr", []byte("ff"), 0)
		_ = unix.Setxattr(ctrl, "user.mergerfs.cache.statfs", []byte("60"), 0)
		log.Printf("live-updated MergerFS branches on %s: %s (func.getattr=ff, cache.statfs=60)", cfg.MergedMount, spec)
	default:
		log.Fatalf("unknown mergerfs subcommand %q (expected 'fstab' or 'sync')", sub)
	}
}

func runSyncCritical(args []string) {
	fs := flag.NewFlagSet("sync-critical", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
	dryRun := fs.Bool("dry-run", false, "Preview files that would be mirrored without writing")
	_ = fs.Parse(args)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}
	sum, err := critical.Sync(cfg, *dryRun)
	if err != nil {
		log.Fatalf("sync-critical error: %v", err)
	}
	log.Printf("sync-critical complete: target_pools=%d files_synced=%d files_pruned=%d bytes=%s",
		sum.TargetTiers, sum.FilesSynced, sum.FilesPruned, humanize.IBytes(sum.BytesSynced))
}

func runBoost(args []string) {
	fs := flag.NewFlagSet("boost", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
	reads := fs.Int64("reads", 6, "Synthetic read count to add (default 6 -> qualifies for Tier 0/1 promotion)")
	_ = fs.Parse(args)

	if fs.NArg() < 1 {
		log.Fatalf("usage: g33k-storage boost [--config ...] [--reads 6] <relative-path>")
	}
	rel := strings.TrimPrefix(filepath.ToSlash(filepath.Clean(fs.Arg(0))), "/")

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}
	st, err := openStore(cfg)
	if err != nil {
		log.Fatalf("open state DB %s: %v", cfg.DatabasePath, err)
	}
	defer st.Close()

	err = st.RecordReadBatch([]store.ReadEvent{
		{
			TierID:  "manual-boost",
			RelPath: rel,
			RelDir:  filepath.ToSlash(filepath.Dir(rel)),
			Count:   *reads,
		},
	}, time.Now().Unix(), cfg.Heat.HalfLifeHours)
	if err != nil {
		log.Fatalf("boost error: %v", err)
	}
	fmt.Printf("Boosted %q (+%d heat) — run `g33k-storage plan` or `run` to promote.\n", rel, *reads)
}

func runBeesGuard(args []string) {
	fs := flag.NewFlagSet("bees-guard", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
	enforce := fs.Bool("enforce", false, "Stop beesd unit if unallocated space is below threshold")
	_ = fs.Parse(args)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}

	unsafeCount := 0
	for _, t := range cfg.Tiers {
		if t.FSType != "btrfs" || t.BeesUnit == "" {
			continue
		}
		u, err := btrfs.InspectTierMount(t.MountPoint, t.FSType, t.RequiresMountPoint())
		if err != nil {
			log.Printf("[bees-guard] %s: cannot inspect %s: %v", t.ID, t.MountPoint, err)
			continue
		}
		if !t.ReadOnly && u.KernelReadOnly {
			unsafeCount++
			log.Printf("[bees-guard] DEGRADED_RO %s: filesystem is mounted read-only in kernel", t.ID)
			if *enforce {
				log.Printf("[bees-guard] stopping %s on degraded read-only tier", t.BeesUnit)
				_ = exec.Command("systemctl", "stop", t.BeesUnit).Run()
			}
			continue
		}
		if u.HasBtrfsDetail && u.UnallocatedPct() < t.MinUnallocatedPct {
			unsafeCount++
			log.Printf("[bees-guard] UNSAFE %s: unallocated %.2f%% (%s) < min %.2f%%",
				t.ID, u.UnallocatedPct(), humanize.IBytes(u.UnallocatedBytes), t.MinUnallocatedPct)
			if *enforce {
				log.Printf("[bees-guard] stopping %s to prevent Btrfs metadata ENOSPC", t.BeesUnit)
				_ = exec.Command("systemctl", "stop", t.BeesUnit).Run()
			}
		} else {
			log.Printf("[bees-guard] OK %s: unallocated %.2f%% (%s)",
				t.ID, u.UnallocatedPct(), humanize.IBytes(u.UnallocatedBytes))
		}
	}
	if unsafeCount > 0 && !*enforce {
		os.Exit(2)
	}
}

type stringSliceFlag []string

func (s *stringSliceFlag) String() string {
	return strings.Join(*s, ",")
}

func (s *stringSliceFlag) Set(val string) error {
	*s = append(*s, val)
	return nil
}

type targetFilterFlags struct {
	maxTier      *string
	includeTiers stringSliceFlag
	excludeTiers stringSliceFlag
	targetTiers  stringSliceFlag
	recallTiers  stringSliceFlag
}

func registerTargetFilterFlags(fs *flag.FlagSet) *targetFilterFlags {
	f := &targetFilterFlags{}
	f.maxTier = fs.String("max-tier", "", "Maximum tier rank or tier ID to include (e.g. 3 or nas-iscsi); higher-ranked tiers are skipped")
	fs.Var(&f.includeTiers, "include-tiers", "Comma-separated tier IDs or ranks to include in run (repeatable)")
	fs.Var(&f.excludeTiers, "exclude-tiers", "Comma-separated tier IDs or ranks to exclude from run (repeatable)")
	fs.Var(&f.targetTiers, "target-tiers", "Comma-separated destination tier IDs or ranks allowed to receive moves (repeatable)")
	fs.Var(&f.recallTiers, "recall-small-files", "Comma-separated tier IDs or ranks to enable recall_small_files on for this invocation (repeatable)")
	return f
}

func (f *targetFilterFlags) parse(cfg *config.Config) (planner.TargetFilter, error) {
	if err := planner.EnableRecall(cfg, f.recallTiers); err != nil {
		return planner.TargetFilter{}, err
	}
	return planner.ParseTargetFilter(cfg, *f.maxTier, f.includeTiers, f.excludeTiers, f.targetTiers)
}

func openStoreReadOptional(cfg *config.Config) (*store.Store, error) {
	if _, err := os.Stat(cfg.DatabasePath); err != nil {
		return nil, err
	}
	return openStore(cfg)
}
