package planner

import (
	"context"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/store"
	"github.com/PBXg33k/g33k-storage/internal/tiercheck"
)

type ActionKind string

const (
	ActionPromote    ActionKind = "promote"
	ActionPolicyMove ActionKind = "policy-align"
	ActionDemote     ActionKind = "demote"
	ActionRecall     ActionKind = "recall"
)

type InodeGroup struct {
	TierID      string
	TierRank    int
	Dev         uint64
	Ino         uint64
	Nlink       uint64
	Size        int64
	AtimeSec    int64
	AtimeNsec   int64
	MtimeSec    int64
	MtimeNsec   int64
	Mode        uint32
	Uid         uint32
	Gid         uint32
	RelPaths    []string // >1 when hardlinked inside StorageRoot
	HeatScore   float64
	DirHeat     float64
	IdleDays    float64
	MinRank     int
	MaxRank     int
	MatchedRule string
}

type MoveOp struct {
	Kind           ActionKind `json:"kind"`
	Reason         string     `json:"reason"`
	SrcTierID      string     `json:"src_tier"`
	DstTierID      string     `json:"dst_tier"`
	RescueReadOnly bool       `json:"rescue_read_only,omitempty"`
	Group          InodeGroup `json:"group"`
}

type ShadowDuplicate struct {
	RelPath string   `json:"rel_path"`
	Tiers   []string `json:"tiers"`
	Size    int64    `json:"size"`
}

type TierSnapshot struct {
	Tier             config.TierConfig `json:"tier"`
	Usage            btrfs.Usage       `json:"usage"`
	ProjectedUsed    uint64            `json:"projected_used"`
	ProjectedUsedPct float64           `json:"projected_used_pct"`
	FileCount        int               `json:"file_count"`
	Missing          bool              `json:"missing"`
	DegradedReadOnly bool              `json:"degraded_read_only"`
	FilteredOut      bool              `json:"filtered_out,omitempty"`
	TargetExcluded   bool              `json:"target_excluded,omitempty"`
	MinFileSize      *MinFileSizeStats `json:"min_file_size_stats,omitempty"` // nil when the tier has no min_file_size
}

// MinFileSizeStats counts files (hardlink groups count once) affected by a tier's min_file_size.
// Held and Rerouted only cover files this pass actually tried to place on the tier, where the tier
// had room and only min_file_size ruled it out.
type MinFileSizeStats struct {
	HeldFiles     int    `json:"held_files"` // no other allowed tier took the file: stays where it is
	HeldBytes     uint64 `json:"held_bytes"`
	ReroutedFiles int    `json:"rerouted_files"` // placed on another allowed tier instead
	ReroutedBytes uint64 `json:"rerouted_bytes"`
	ExistingFiles int    `json:"existing_files"` // already on the tier and below the minimum
	ExistingBytes uint64 `json:"existing_bytes"`
	RecallFiles   int    `json:"recall_files"` // of those, planned to leave in this pass because of recall_small_files
	RecallBytes   uint64 `json:"recall_bytes"`
}

type Plan struct {
	GeneratedAt   time.Time         `json:"generated_at"`
	Filter        *TargetFilter     `json:"filter,omitempty"`
	Tiers         []TierSnapshot    `json:"tiers"`
	DegradedTiers []string          `json:"degraded_tiers,omitempty"`
	SkippedTiers  []string          `json:"skipped_tiers,omitempty"`
	Moves         []MoveOp          `json:"moves"`
	Shadows       []ShadowDuplicate `json:"shadow_duplicates"`
	TotalBytes    uint64            `json:"total_bytes"`
}

// TargetFilter restricts which tiers participate in a planner/mover pass and which tiers may receive moves.
//
//   - MaxTierRank, IncludeTiers, and ExcludeTiers control active tier participation: excluded tiers are completely
//     bypassed (never inspected, scanned, swept for temp files, read from, or written to).
//   - TargetTiers further restricts which active writable tiers may be chosen as move destinations (`dst_tier`),
//     while keeping other active tiers eligible as move sources.
//   - SkipTargetTiers is the opposite: these tiers are never chosen as a destination (no promotion, demotion,
//     policy move or recall into them), but are still scanned and can still be drained as a source. A move
//     that would have landed there goes to the next allowed rank instead.
type TargetFilter struct {
	MaxTierRank     *int     `json:"max_tier_rank,omitempty"`
	IncludeTiers    []string `json:"include_tiers,omitempty"`
	ExcludeTiers    []string `json:"exclude_tiers,omitempty"`
	TargetTiers     []string `json:"target_tiers,omitempty"`
	SkipTargetTiers []string `json:"skip_target_tiers,omitempty"`
}

func (f TargetFilter) IsZero() bool {
	return f.MaxTierRank == nil && len(f.IncludeTiers) == 0 && len(f.ExcludeTiers) == 0 &&
		len(f.TargetTiers) == 0 && len(f.SkipTargetTiers) == 0
}

func (f TargetFilter) AllowsActiveTier(t config.TierConfig) bool {
	if f.MaxTierRank != nil && t.Rank > *f.MaxTierRank {
		return false
	}
	if len(f.IncludeTiers) > 0 && !containsStr(f.IncludeTiers, t.ID) {
		return false
	}
	if containsStr(f.ExcludeTiers, t.ID) {
		return false
	}
	return true
}

func (f TargetFilter) AllowsTargetTier(t config.TierConfig) bool {
	if !f.AllowsActiveTier(t) {
		return false
	}
	if len(f.TargetTiers) > 0 && !containsStr(f.TargetTiers, t.ID) {
		return false
	}
	if containsStr(f.SkipTargetTiers, t.ID) {
		return false
	}
	return true
}

func (f TargetFilter) ActiveTierIDs(cfg *config.Config) []string {
	var out []string
	for _, t := range cfg.Tiers {
		if f.AllowsActiveTier(t) {
			out = append(out, t.ID)
		}
	}
	return out
}

func (f TargetFilter) AllowedTargetTierIDs(cfg *config.Config) []string {
	var out []string
	for _, t := range cfg.Tiers {
		if !t.ReadOnly && f.AllowsTargetTier(t) {
			out = append(out, t.ID)
		}
	}
	return out
}

func (f TargetFilter) String() string {
	var parts []string
	if f.MaxTierRank != nil {
		parts = append(parts, fmt.Sprintf("max_tier_rank=%d", *f.MaxTierRank))
	}
	if len(f.IncludeTiers) > 0 {
		parts = append(parts, fmt.Sprintf("include=[%s]", strings.Join(f.IncludeTiers, ",")))
	}
	if len(f.ExcludeTiers) > 0 {
		parts = append(parts, fmt.Sprintf("exclude=[%s]", strings.Join(f.ExcludeTiers, ",")))
	}
	if len(f.TargetTiers) > 0 {
		parts = append(parts, fmt.Sprintf("targets=[%s]", strings.Join(f.TargetTiers, ",")))
	}
	if len(f.SkipTargetTiers) > 0 {
		parts = append(parts, fmt.Sprintf("skip_targets=[%s]", strings.Join(f.SkipTargetTiers, ",")))
	}
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, " ")
}

// ParseTargetFilter resolves and validates CLI tier filter specifications (tier IDs or numeric ranks) against cfg.
func ParseTargetFilter(
	cfg *config.Config,
	maxTierSpec string,
	includeSpecs, excludeSpecs, targetSpecs, skipTargetSpecs []string,
) (TargetFilter, error) {
	var f TargetFilter

	maxTierSpec = strings.TrimSpace(maxTierSpec)
	if maxTierSpec != "" {
		matchedID := false
		for _, t := range cfg.Tiers {
			if t.ID == maxTierSpec {
				r := t.Rank
				f.MaxTierRank = &r
				matchedID = true
				break
			}
		}
		if !matchedID {
			r, err := strconv.Atoi(maxTierSpec)
			if err != nil {
				return TargetFilter{}, fmt.Errorf("unknown tier %q for --max-tier (configured tiers: %s)", maxTierSpec, formatConfiguredTiers(cfg))
			}
			if r < 0 {
				return TargetFilter{}, fmt.Errorf("invalid --max-tier %d: rank must be >= 0", r)
			}
			f.MaxTierRank = &r
		}
	}

	var err error
	if f.IncludeTiers, err = resolveTierSpecs(cfg, "--include-tiers", includeSpecs); err != nil {
		return TargetFilter{}, err
	}
	if f.ExcludeTiers, err = resolveTierSpecs(cfg, "--exclude-tiers", excludeSpecs); err != nil {
		return TargetFilter{}, err
	}
	if f.TargetTiers, err = resolveTierSpecs(cfg, "--target-tiers", targetSpecs); err != nil {
		return TargetFilter{}, err
	}
	if f.SkipTargetTiers, err = resolveTierSpecs(cfg, "--skip-target-tiers", skipTargetSpecs); err != nil {
		return TargetFilter{}, err
	}

	if !f.IsZero() {
		if len(f.ActiveTierIDs(cfg)) == 0 {
			return TargetFilter{}, fmt.Errorf("target filter (%s) excludes all configured tiers", f.String())
		}
		if (len(f.TargetTiers) > 0 || len(f.SkipTargetTiers) > 0) && len(f.AllowedTargetTierIDs(cfg)) == 0 {
			return TargetFilter{}, fmt.Errorf("target filter (%s) leaves no writable destination tiers", f.String())
		}
	}
	return f, nil
}

func resolveTierSpecs(cfg *config.Config, flagName string, specs []string) ([]string, error) {
	if len(specs) == 0 {
		return nil, nil
	}
	var out []string
	seen := make(map[string]bool)
	add := func(id string) {
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}

	tokens := 0
	for _, raw := range specs {
		for _, part := range strings.Split(raw, ",") {
			tok := strings.TrimSpace(part)
			if tok == "" {
				continue
			}
			tokens++
			matchedID := false
			for _, t := range cfg.Tiers {
				if t.ID == tok {
					add(t.ID)
					matchedID = true
					break
				}
			}
			if matchedID {
				continue
			}
			if r, err := strconv.Atoi(tok); err == nil {
				matchedRank := false
				for _, t := range cfg.Tiers {
					if t.Rank == r {
						add(t.ID)
						matchedRank = true
					}
				}
				if !matchedRank {
					return nil, fmt.Errorf("no tier with rank %d for %s (configured tiers: %s)", r, flagName, formatConfiguredTiers(cfg))
				}
				continue
			}
			return nil, fmt.Errorf("unknown tier %q for %s (configured tiers: %s)", tok, flagName, formatConfiguredTiers(cfg))
		}
	}
	if tokens == 0 {
		return nil, fmt.Errorf("%s requires at least one tier ID or rank", flagName)
	}
	return out, nil
}

// EnableRecall turns on recall_small_files for the given tier IDs or ranks and revalidates cfg.
func EnableRecall(cfg *config.Config, specs []string) error {
	ids, err := resolveTierSpecs(cfg, "--recall-small-files", specs)
	if err != nil {
		return err
	}
	for i := range cfg.Tiers {
		if containsStr(ids, cfg.Tiers[i].ID) {
			cfg.Tiers[i].RecallSmallFiles = true
		}
	}
	return cfg.NormalizeAndValidate()
}

func formatConfiguredTiers(cfg *config.Config) string {
	parts := make([]string, 0, len(cfg.Tiers))
	for _, t := range cfg.Tiers {
		parts = append(parts, fmt.Sprintf("%s[rank=%d]", t.ID, t.Rank))
	}
	return strings.Join(parts, ", ")
}

func containsStr(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

type InspectMountFunc func(mountPoint string, fsType string) (btrfs.Usage, error)

type Options struct {
	InspectMount InspectMountFunc
	Filter       TargetFilter
	// WholeBacklog ignores max_bytes_per_run and max_recall_files_per_run, so the plan shows where every
	// tier ends up once all pending moves are done, instead of what a single run would do.
	WholeBacklog bool
}

func BuildPlan(cfg *config.Config, st *store.Store) (*Plan, error) {
	return BuildPlanWithOptions(context.Background(), cfg, st, Options{})
}

func BuildPlanWithInspector(cfg *config.Config, st *store.Store, inspect InspectMountFunc) (*Plan, error) {
	return BuildPlanWithOptions(context.Background(), cfg, st, Options{InspectMount: inspect})
}

// BuildPlanWithOptions scans every active tier and plans the moves. Cancelling ctx stops the tier scans and the
// planning passes; it then returns ctx.Err() and no plan.
func BuildPlanWithOptions(ctx context.Context, cfg *config.Config, st *store.Store, opts Options) (*Plan, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	inspect := opts.InspectMount
	if inspect == nil {
		inspect = btrfs.InspectMount
	}
	filter := opts.Filter

	now := time.Now()
	nowUnix := now.Unix()

	var fileHeat, dirHeat map[string]float64
	var heatSnap *store.HeatSnapshot
	// clock is what idle age counts from; see mover.idle_source.
	clock := idleClock{heat: cfg.Mover.IdleSource == config.IdleSourceHeat}
	if st != nil {
		var err error
		heatSnap, err = st.LoadHeatSnapshot(nowUnix, cfg.Heat.HalfLifeHours)
		if err != nil {
			return nil, fmt.Errorf("load heat snapshot: %w", err)
		}
		fileHeat = heatSnap.FileHeat
		dirHeat = heatSnap.DirHeat
		clock.lastRead = heatSnap.FileLastRead
	}

	skipExt := make(map[string]bool, len(cfg.Mover.SkipExtensions))
	for _, e := range cfg.Mover.SkipExtensions {
		skipExt[strings.ToLower(e)] = true
	}

	snapshots := make([]TierSnapshot, len(cfg.Tiers))
	tierGroups := make([][]*InodeGroup, len(cfg.Tiers))
	var skippedTiers []string

	var wg sync.WaitGroup
	for idx, tier := range cfg.Tiers {
		if !filter.AllowsActiveTier(tier) {
			snapshots[idx] = TierSnapshot{
				Tier:           tier,
				FilteredOut:    true,
				TargetExcluded: true,
			}
			skippedTiers = append(skippedTiers, tier.ID)
			continue
		}
		wg.Add(1)
		go func(i int, t config.TierConfig) {
			defer wg.Done()
			snap := TierSnapshot{
				Tier:           t,
				TargetExcluded: !filter.AllowsTargetTier(t),
			}
			if err := tiercheck.Verify(t); err != nil {
				snap.Missing = true
				snapshots[i] = snap
				return
			}
			usage, err := inspect(t.MountPoint, t.FSType)
			if err != nil {
				snap.Missing = true
				snapshots[i] = snap
				return
			}
			snap.Usage = usage
			snap.ProjectedUsed = usage.UsedBytes
			snap.DegradedReadOnly = !t.ReadOnly && usage.KernelReadOnly

			groups, fileCount := scanTierRoot(ctx, cfg, t, fileHeat, dirHeat, clock, skipExt, nowUnix)
			snap.FileCount = fileCount
			if t.MinFileSizeParsed > 0 {
				snap.MinFileSize = &MinFileSizeStats{}
				for _, g := range groups {
					if !t.AcceptsFileSize(g.Size) {
						snap.MinFileSize.ExistingFiles++
						snap.MinFileSize.ExistingBytes += uint64(g.Size)
					}
				}
			}
			snapshots[i] = snap
			tierGroups[i] = groups
		}(idx, tier)
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Detect shadowed relative paths across multiple tiers
	pathTiers := make(map[string][]string)
	pathSizes := make(map[string]int64)
	for i, groups := range tierGroups {
		tid := cfg.Tiers[i].ID
		for _, g := range groups {
			for _, rp := range g.RelPaths {
				pathTiers[rp] = append(pathTiers[rp], tid)
				pathSizes[rp] = g.Size
			}
		}
	}
	var shadows []ShadowDuplicate
	shadowSet := make(map[string]bool)
	for rp, tids := range pathTiers {
		if len(tids) > 1 {
			shadowSet[rp] = true
			shadows = append(shadows, ShadowDuplicate{
				RelPath: rp,
				Tiers:   tids,
				Size:    pathSizes[rp],
			})
		}
	}
	sort.Slice(shadows, func(i, j int) bool { return shadows[i].RelPath < shadows[j].RelPath })

	tierIdxByID := make(map[string]int, len(cfg.Tiers))
	for i, t := range cfg.Tiers {
		tierIdxByID[t.ID] = i
	}

	minAgeSec := int64(cfg.Mover.MinFileAgeMinutes) * 60
	maxRunBytes := cfg.Mover.MaxBytesPerRunParsed
	maxRecallFiles := cfg.Mover.MaxRecallFilesPerRun
	if opts.WholeBacklog {
		maxRunBytes, maxRecallFiles = 0, math.MaxInt
	}
	var totalPlanned uint64
	var moves []MoveOp
	plannedGroup := make(map[string]bool) // "tierID:ino"

	var degradedTiers []string
	for _, s := range snapshots {
		if s.DegradedReadOnly {
			degradedTiers = append(degradedTiers, s.Tier.ID)
		}
	}

	// canAccept reports whether the destination can take bytes without going over ceilingPct (see fillCeiling).
	canAccept := func(dstIdx int, bytes uint64, ceilingPct float64) bool {
		ds := &snapshots[dstIdx]
		if ds.Missing || ds.FilteredOut || ds.TargetExcluded || ds.Tier.ReadOnly || ds.DegradedReadOnly || ds.Usage.TotalBytes == 0 {
			return false
		}
		newUsed := ds.ProjectedUsed + bytes
		if newUsed > ds.Usage.TotalBytes {
			return false
		}
		freeAfter := ds.Usage.TotalBytes - newUsed
		if ds.Tier.MinFreeBytesParsed > 0 && freeAfter < ds.Tier.MinFreeBytesParsed {
			return false
		}
		newPct := (float64(newUsed) / float64(ds.Usage.TotalBytes)) * 100.0
		return newPct <= ceilingPct
	}

	// fillCeiling is how full a move may make its destination:
	//   - into a slower tier (demotions, downward policy moves): the destination's high watermark;
	//   - into a faster tier (promotions, recalls, upward policy moves): its promote_ceiling_pct (default the low
	//     watermark), so the room between low and high stays free for new writes instead of being refilled;
	//   - rescues off a read-only/degraded tier: the high watermark, getting data off comes first;
	//   - proactive drains: the destination's low watermark, so a drain never pushes the next tier into demotion.
	fillCeiling := func(srcIdx, dstIdx int, drain bool) float64 {
		dst, src := &snapshots[dstIdx], &snapshots[srcIdx]
		switch {
		case drain:
			return dst.Tier.LowWatermarkPct
		case src.DegradedReadOnly || src.Tier.ReadOnly:
			return dst.Tier.HighWatermarkPct
		case dst.Tier.Rank < src.Tier.Rank:
			return dst.Tier.PromoteCeilingPct
		default:
			return dst.Tier.HighWatermarkPct
		}
	}

	// findWritableDestAtRank also returns tiers at that rank that had room but whose min_file_size excludes the file.
	findWritableDestAtRank := func(srcIdx, targetRank int, size int64, drain bool) (dstIdx int, ok bool, tooSmallFor []int) {
		for i, t := range cfg.Tiers {
			if t.Rank != targetRank || t.ReadOnly || !canAccept(i, uint64(size), fillCeiling(srcIdx, i, drain)) {
				continue
			}
			if !t.AcceptsFileSize(size) {
				tooSmallFor = append(tooSmallFor, i)
				continue
			}
			return i, true, tooSmallFor
		}
		return -1, false, tooSmallFor
	}

	// movable is false for groups already planned in this pass or currently shadowed across tiers
	// (avoid clobbering until deduplicated).
	groupKey := func(g *InodeGroup) string { return fmt.Sprintf("%s:%d", g.TierID, g.Ino) }
	movable := func(g *InodeGroup) bool {
		if plannedGroup[groupKey(g)] {
			return false
		}
		for _, rp := range g.RelPaths {
			if shadowSet[rp] {
				return false
			}
		}
		return true
	}

	commitMove := func(kind ActionKind, reason string, srcIdx, dstIdx int, g *InodeGroup) bool {
		sz := uint64(g.Size)
		if maxRunBytes > 0 && (totalPlanned+sz > maxRunBytes || (sz == 0 && totalPlanned >= maxRunBytes)) {
			return false
		}
		if !movable(g) {
			return false
		}
		plannedGroup[groupKey(g)] = true
		rescueRO := snapshots[srcIdx].DegradedReadOnly || snapshots[srcIdx].Tier.ReadOnly
		if !rescueRO {
			if snapshots[srcIdx].ProjectedUsed >= sz {
				snapshots[srcIdx].ProjectedUsed -= sz
			} else {
				snapshots[srcIdx].ProjectedUsed = 0
			}
		}
		snapshots[dstIdx].ProjectedUsed += sz
		totalPlanned += sz
		moves = append(moves, MoveOp{
			Kind:           kind,
			Reason:         reason,
			SrcTierID:      snapshots[srcIdx].Tier.ID,
			DstTierID:      snapshots[dstIdx].Tier.ID,
			RescueReadOnly: rescueRO,
			Group:          *g,
		})
		return true
	}

	// placeInRanks is the only way a pass picks a destination: it scans ranks from..to in steps of step
	// (+1 slower, -1 faster; an empty range moves nothing) and
	// commits the move to the first tier that has room and accepts the file size. A tier whose min_file_size
	// excludes the file is passed over, so the scan continues with the remaining allowed ranks.
	// heldFor remembers which tiers held a group back, so a group evaluated by several passes counts once and
	// stops counting as held if a later pass does move it.
	heldFor := make(map[*InodeGroup][]int)
	placeInRanksFill := func(kind ActionKind, srcIdx int, g *InodeGroup, from, to, step int, drain bool, reason func() string) bool {
		var tooSmallFor []int
		for r := from; (to-r)*step >= 0; r += step {
			dstIdx, ok, small := findWritableDestAtRank(srcIdx, r, g.Size, drain)
			tooSmallFor = append(tooSmallFor, small...)
			if ok {
				if !commitMove(kind, reason(), srcIdx, dstIdx, g) {
					return false
				}
				delete(heldFor, g)
				for _, i := range tooSmallFor {
					snapshots[i].MinFileSize.ReroutedFiles++
					snapshots[i].MinFileSize.ReroutedBytes += uint64(g.Size)
				}
				return true
			}
		}
		if len(tooSmallFor) > 0 && movable(g) {
			heldFor[g] = tooSmallFor
		}
		return false
	}
	placeInRanks := func(kind ActionKind, srcIdx int, g *InodeGroup, from, to, step int, reason func() string) bool {
		return placeInRanksFill(kind, srcIdx, g, from, to, step, false, reason)
	}

	isRecentlyModified := func(g *InodeGroup) bool {
		return (nowUnix - g.MtimeSec) < minAgeSec
	}

	// recall_small_files candidates, smallest first (most objects removed per byte moved). Up to 10% of
	// max_bytes_per_run is set aside for them so a large demotion backlog cannot starve recalls forever.
	type recallCandidate struct {
		srcIdx int
		g      *InodeGroup
	}
	var recalls []recallCandidate
	for srcIdx, groups := range tierGroups {
		t := cfg.Tiers[srcIdx]
		if !t.RecallSmallFiles || t.ReadOnly || snapshots[srcIdx].DegradedReadOnly {
			continue
		}
		for _, g := range groups {
			// Empty files hold no data blocks, and unlinking a file with links outside StorageRoot frees nothing.
			if g.Size > 0 && !t.AcceptsFileSize(g.Size) && !isRecentlyModified(g) &&
				uint64(len(g.RelPaths)) >= g.Nlink && movable(g) {
				recalls = append(recalls, recallCandidate{srcIdx, g})
			}
		}
	}
	sort.Slice(recalls, func(i, j int) bool {
		if recalls[i].g.Size != recalls[j].g.Size {
			return recalls[i].g.Size < recalls[j].g.Size
		}
		return recalls[i].g.RelPaths[0] < recalls[j].g.RelPaths[0]
	})
	fullRunBytes := maxRunBytes
	if maxRunBytes > 0 {
		var reserve uint64
		for _, rc := range recalls[:min(len(recalls), maxRecallFiles)] {
			reserve += uint64(rc.g.Size)
		}
		maxRunBytes -= min(reserve, maxRunBytes/10)
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Pass 1: Policy Alignment (skip degraded/RO source tiers since source unlink would fail with EROFS)
	for srcIdx, groups := range tierGroups {
		srcTier := cfg.Tiers[srcIdx]
		if snapshots[srcIdx].FilteredOut || srcTier.ReadOnly || snapshots[srcIdx].DegradedReadOnly {
			continue
		}
		for _, g := range groups {
			if isRecentlyModified(g) {
				continue
			}
			if srcTier.Rank > g.MaxRank {
				// Needs upward policy move into [g.MinRank .. g.MaxRank]
				placeInRanks(ActionPolicyMove, srcIdx, g, g.MaxRank, g.MinRank, -1, func() string {
					return fmt.Sprintf("rule %q caps max_tier_rank=%d", g.MatchedRule, g.MaxRank)
				})
			} else if srcTier.Rank < g.MinRank {
				// Needs downward policy move into [g.MinRank .. g.MaxRank]
				placeInRanks(ActionPolicyMove, srcIdx, g, g.MinRank, g.MaxRank, 1, func() string {
					return fmt.Sprintf("rule %q sets min_tier_rank=%d", g.MatchedRule, g.MinRank)
				})
			}
		}
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Pass 2: Waterfall Demotions FIRST (frees physical space on fast tiers down to LowWatermarkPct before promotions
	// write into them; promotions stop at promote_ceiling_pct, by default that same low watermark)
	tierOrder := make([]int, len(cfg.Tiers))
	for i := range tierOrder {
		tierOrder[i] = i
	}
	sort.Slice(tierOrder, func(i, j int) bool { return cfg.Tiers[tierOrder[i]].Rank < cfg.Tiers[tierOrder[j]].Rank })

	demotableSource := func(snap *TierSnapshot) bool {
		return !snap.Missing && !snap.FilteredOut && !snap.Tier.ReadOnly && !snap.DegradedReadOnly && snap.Usage.TotalBytes > 0
	}
	belowMinFree := func(snap *TierSnapshot) bool {
		if snap.Tier.MinFreeBytesParsed == 0 {
			return false
		}
		if snap.ProjectedUsed >= snap.Usage.TotalBytes {
			return true
		}
		free := snap.Usage.TotalBytes - snap.ProjectedUsed
		return free < snap.Tier.MinFreeBytesParsed
	}
	projectedPct := func(snap *TierSnapshot) float64 {
		return (float64(snap.ProjectedUsed) / float64(snap.Usage.TotalBytes)) * 100.0
	}
	reachedLowTarget := func(snap *TierSnapshot) bool {
		return !belowMinFree(snap) && projectedPct(snap) <= snap.Tier.LowWatermarkPct
	}
	// demoteCandidates returns the tier's demotable files, coldest first: normal ones have been idle for at least
	// min_demote_idle_days, emergency ones not yet (only used to restore min_free_bytes).
	demoteCandidates := func(srcIdx int) (normal, emergency []*InodeGroup) {
		snap := &snapshots[srcIdx]
		minIdle := cfg.Mover.MinDemoteIdleDays[snap.Tier.Rank]
		for _, g := range tierGroups[srcIdx] {
			if g.Size <= 0 || isRecentlyModified(g) {
				continue
			}
			// Never demote beyond rule MaxRank or if external hardlinks outside StorageRoot exist
			if snap.Tier.Rank >= g.MaxRank {
				continue
			}
			if uint64(len(g.RelPaths)) < g.Nlink {
				// Hardlinked outside StorageRoot on same FS; unlinking wouldn't free blocks
				continue
			}
			if g.HeatScore >= cfg.Heat.PromoteScoreThreshold {
				continue
			}
			if g.IdleDays >= minIdle {
				normal = append(normal, g)
			} else {
				emergency = append(emergency, g)
			}
		}
		for _, list := range [][]*InodeGroup{normal, emergency} {
			sort.Slice(list, func(i, j int) bool { return coldEvictionScore(list[i]) > coldEvictionScore(list[j]) })
		}
		return normal, emergency
	}

	for _, srcIdx := range tierOrder {
		snap := &snapshots[srcIdx]
		if !demotableSource(snap) {
			continue
		}
		if !belowMinFree(snap) && projectedPct(snap) <= snap.Tier.HighWatermarkPct {
			continue
		}
		normalCandidates, emergencyCandidates := demoteCandidates(srcIdx)

		for _, g := range normalCandidates {
			if reachedLowTarget(snap) {
				break
			}
			placeInRanks(ActionDemote, srcIdx, g, snap.Tier.Rank+1, g.MaxRank, 1, func() string {
				return fmt.Sprintf("tier %s above watermark; idle %.1fd, heat %.2f", snap.Tier.ID, g.IdleDays, g.HeatScore)
			})
		}

		// Emergency min_free_bytes age bypass: if free space is STILL below min_free_bytes after exhausting
		// aged files, bypass min_demote_idle_days just enough to restore the min_free_bytes floor.
		if belowMinFree(snap) && len(emergencyCandidates) > 0 {
			for _, g := range emergencyCandidates {
				if !belowMinFree(snap) {
					break
				}
				placeInRanks(ActionDemote, srcIdx, g, snap.Tier.Rank+1, g.MaxRank, 1, func() string {
					return fmt.Sprintf("tier %s below min_free_bytes (age bypass); idle %.1fd, heat %.2f", snap.Tier.ID, g.IdleDays, g.HeatScore)
				})
			}
		}
	}

	// Build sliding lookahead pre-stage set across active binge folders:
	// For each folder with DirHeat >= PrestageSeasonThreshold, find the most recently read file (cursor)
	// and select at most the next `PrestageLookaheadCount` unread files sorting after `cursor` across ALL tiers.
	// Counting across all tiers ensures episodes already promoted on an earlier run count toward the buffer,
	// preventing runaway S3 downloads if the user pauses watching.
	prestageSet := computeSlidingPrestageSet(cfg, tierGroups, heatSnap)

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Pass 3: Heat-Driven Promotions (Cold tiers rank >= 2 -> Warm/Hot, including rescuing hot files off degraded RO tiers)
	type promoCandidate struct {
		srcIdx int
		g      *InodeGroup
		score  float64
		reason string
		target int
	}
	var promos []promoCandidate
	for srcIdx, groups := range tierGroups {
		srcTier := cfg.Tiers[srcIdx]
		if srcTier.Rank < 2 {
			continue
		}
		for _, g := range groups {
			if isRecentlyModified(g) {
				continue
			}
			targetRank := -1
			reason := ""
			if g.HeatScore >= cfg.Heat.HotScoreThreshold && g.MinRank == 0 {
				targetRank = 0
				reason = fmt.Sprintf("hot read score %.2f >= %.2f", g.HeatScore, cfg.Heat.HotScoreThreshold)
			} else if g.HeatScore >= cfg.Heat.PromoteScoreThreshold {
				targetRank = cfg.Heat.PromoteTargetRank
				reason = fmt.Sprintf("repeat read score %.2f >= %.2f", g.HeatScore, cfg.Heat.PromoteScoreThreshold)
			} else if srcTier.Rank >= 3 && isGroupInSet(g, prestageSet) {
				targetRank = cfg.Heat.PromoteTargetRank
				reason = fmt.Sprintf("season lookahead (next %d unread)", cfg.Heat.PrestageLookaheadCount)
			}
			if targetRank >= 0 {
				if targetRank < g.MinRank {
					targetRank = g.MinRank
				}
				if targetRank < srcTier.Rank {
					promos = append(promos, promoCandidate{
						srcIdx: srcIdx,
						g:      g,
						score:  g.HeatScore + 0.25*g.DirHeat,
						reason: reason,
						target: targetRank,
					})
				}
			}
		}
	}
	sort.Slice(promos, func(i, j int) bool { return promos[i].score > promos[j].score })
	for _, p := range promos {
		placeInRanks(ActionPromote, p.srcIdx, p.g, p.target, cfg.Tiers[p.srcIdx].Rank-1, 1, func() string { return p.reason })
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Pass 4: Recall files below their tier's min_file_size (recall_small_files) to the nearest faster tier that
	// accepts them. Last, so demotions have already made room and everything else has priority. No loop is
	// possible: min_file_size keeps the file from being placed back.
	maxRunBytes = fullRunBytes
	recalled := 0
	for _, rc := range recalls {
		if recalled >= maxRecallFiles {
			break
		}
		src := &snapshots[rc.srcIdx]
		from := min(src.Tier.Rank-1, rc.g.MaxRank)
		if placeInRanks(ActionRecall, rc.srcIdx, rc.g, from, rc.g.MinRank, -1, func() string {
			return fmt.Sprintf("below tier %s min_file_size %s", src.Tier.ID, src.Tier.MinFileSize)
		}) {
			recalled++
			src.MinFileSize.RecallFiles++
			src.MinFileSize.RecallBytes += uint64(rc.g.Size)
		}
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Pass 5: Proactive drain (mover.proactive_drain). Tiers still above their low watermark demote aged cold files
	// down to it, but only into tiers that stay at or below their own low watermark, so a drain never starts a
	// demotion further down. Last, so it only uses run budget nothing else needed. Without it a tier between its
	// watermarks keeps its cold files until it goes over the high watermark.
	if cfg.Mover.ProactiveDrain {
		for _, srcIdx := range tierOrder {
			snap := &snapshots[srcIdx]
			if !demotableSource(snap) || reachedLowTarget(snap) {
				continue
			}
			normalCandidates, _ := demoteCandidates(srcIdx)
			for _, g := range normalCandidates {
				if reachedLowTarget(snap) {
					break
				}
				placeInRanksFill(ActionDemote, srcIdx, g, snap.Tier.Rank+1, g.MaxRank, 1, true, func() string {
					return fmt.Sprintf("proactive drain: tier %s above low watermark; idle %.1fd, heat %.2f", snap.Tier.ID, g.IdleDays, g.HeatScore)
				})
			}
		}
	}

	for g, tiers := range heldFor {
		for _, i := range tiers {
			snapshots[i].MinFileSize.HeldFiles++
			snapshots[i].MinFileSize.HeldBytes += uint64(g.Size)
		}
	}

	for i := range snapshots {
		if snapshots[i].Usage.TotalBytes > 0 {
			snapshots[i].ProjectedUsedPct = (float64(snapshots[i].ProjectedUsed) / float64(snapshots[i].Usage.TotalBytes)) * 100.0
		}
	}

	_ = tierIdxByID
	var planFilter *TargetFilter
	if !filter.IsZero() {
		fCopy := filter
		planFilter = &fCopy
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &Plan{
		GeneratedAt:   now,
		Filter:        planFilter,
		Tiers:         snapshots,
		DegradedTiers: degradedTiers,
		SkippedTiers:  skippedTiers,
		Moves:         moves,
		Shadows:       shadows,
		TotalBytes:    totalPlanned,
	}, nil
}

func isGroupInSet(g *InodeGroup, set map[string]bool) bool {
	if len(set) == 0 {
		return false
	}
	for _, rp := range g.RelPaths {
		if set[rp] {
			return true
		}
	}
	return false
}

var seasonFolderRe = regexp.MustCompile(`(?i)^(season|s|part|cour|book|volume|vol\.?)\s*0*([1-9][0-9]*)$`)

func parseSeasonRelDir(relDir string) (seriesParent string, seasonNum int, ok bool) {
	base := filepath.Base(relDir)
	parent := filepath.ToSlash(filepath.Dir(relDir))
	if parent == "." || parent == "" {
		return "", 0, false
	}
	m := seasonFolderRe.FindStringSubmatch(base)
	if len(m) != 3 {
		return "", 0, false
	}
	n, err := strconv.Atoi(m[2])
	if err != nil || n <= 0 {
		return "", 0, false
	}
	return parent, n, true
}

func computeSlidingPrestageSet(
	cfg *config.Config,
	tierGroups [][]*InodeGroup,
	hs *store.HeatSnapshot,
) map[string]bool {
	out := make(map[string]bool)
	if hs == nil || cfg.Heat.PrestageSeasonThreshold <= 0 || cfg.Heat.PrestageLookaheadCount <= 0 || len(hs.DirHeat) == 0 {
		return out
	}

	allDirFiles := make(map[string][]string)
	seen := make(map[string]bool)
	for _, groups := range tierGroups {
		for _, g := range groups {
			for _, rp := range g.RelPaths {
				if seen[rp] {
					continue
				}
				seen[rp] = true
				relDir := filepath.ToSlash(filepath.Dir(rp))
				allDirFiles[relDir] = append(allDirFiles[relDir], rp)
			}
		}
	}

	type seasonBucket struct {
		relDir    string
		seasonNum int
		files     []string
	}
	seriesSeasons := make(map[string][]seasonBucket)
	handledBySeries := make(map[string]bool)

	if cfg.Heat.PrestageCrossSeason {
		for relDir, files := range allDirFiles {
			if parent, sNum, ok := parseSeasonRelDir(relDir); ok {
				cp := append([]string(nil), files...)
				sort.Strings(cp)
				seriesSeasons[parent] = append(seriesSeasons[parent], seasonBucket{
					relDir:    relDir,
					seasonNum: sNum,
					files:     cp,
				})
				handledBySeries[relDir] = true
			}
		}

		for _, buckets := range seriesSeasons {
			var totalHeat float64
			bestSeasonNum := -1
			bestTs := int64(-1)
			bestCursor := ""

			for _, b := range buckets {
				totalHeat += hs.DirHeat[b.relDir]
				if cur, ok := hs.DirCursors[b.relDir]; ok && cur != "" {
					ts := hs.DirLatestTs[b.relDir]
					if ts > bestTs || (ts == bestTs && b.seasonNum > bestSeasonNum) {
						bestTs = ts
						bestSeasonNum = b.seasonNum
						bestCursor = cur
					}
				}
			}
			if totalHeat < cfg.Heat.PrestageSeasonThreshold || bestCursor == "" {
				continue
			}

			sort.Slice(buckets, func(i, j int) bool {
				if buckets[i].seasonNum != buckets[j].seasonNum {
					return buckets[i].seasonNum < buckets[j].seasonNum
				}
				return buckets[i].relDir < buckets[j].relDir
			})

			cursorStem := strings.TrimSuffix(bestCursor, filepath.Ext(bestCursor))
			taken := 0
			for _, b := range buckets {
				if b.seasonNum < bestSeasonNum {
					continue
				}
				for _, rp := range b.files {
					if taken >= cfg.Heat.PrestageLookaheadCount {
						break
					}
					if b.seasonNum == bestSeasonNum {
						stem := strings.TrimSuffix(rp, filepath.Ext(rp))
						if stem <= cursorStem {
							continue
						}
					}
					if hs.FileHeat[rp] >= 0.8 {
						continue
					}
					out[rp] = true
					taken++
				}
				if taken >= cfg.Heat.PrestageLookaheadCount {
					break
				}
			}
		}
	}

	// Single-directory lookahead (used for all folders when PrestageCrossSeason=false, and non-season folders always)
	for relDir, files := range allDirFiles {
		if handledBySeries[relDir] {
			continue
		}
		if hs.DirHeat[relDir] < cfg.Heat.PrestageSeasonThreshold {
			continue
		}
		cursor, ok := hs.DirCursors[relDir]
		if !ok || cursor == "" {
			continue
		}
		cursorStem := strings.TrimSuffix(cursor, filepath.Ext(cursor))
		sort.Strings(files)

		taken := 0
		for _, rp := range files {
			if taken >= cfg.Heat.PrestageLookaheadCount {
				break
			}
			stem := strings.TrimSuffix(rp, filepath.Ext(rp))
			if stem <= cursorStem {
				continue // already passed / watched
			}
			if hs.FileHeat[rp] >= 0.8 {
				continue // already watched out-of-order
			}
			out[rp] = true
			taken++
		}
	}
	return out
}

func coldEvictionScore(g *InodeGroup) float64 {
	sizeFactor := 1.0
	switch {
	case g.Size >= 500*1024*1024: // >= 500 MiB video strongly preferred for cold tiers
		sizeFactor = 2.0
	case g.Size < 16*1024*1024: // < 16 MiB small files kept warmer longer
		sizeFactor = 0.35
	}
	effectiveIdle := math.Max(g.IdleDays, 0.05) // keep sizeFactor meaningful even when IdleDays ~ 0 during emergency bypass
	return (effectiveIdle * sizeFactor) / (1.0 + 4.0*g.HeatScore + 0.5*g.DirHeat)
}

// scanTierRoot walks t's storage root. Once ctx is cancelled it stops walking and returns what it found so far;
// the caller checks ctx and discards the result.
// idleClock gives the time a file was last touched, which its idle age counts from (mover.idle_source).
type idleClock struct {
	// heat counts from mtime and heatd's last recorded read instead of atime.
	heat     bool
	lastRead map[string]int64
}

func (c idleClock) lastTouch(relSlash string, st *syscall.Stat_t) int64 {
	last := st.Mtim.Sec
	if c.heat {
		if r := c.lastRead[relSlash]; r > last {
			last = r
		}
	} else if st.Atim.Sec > last {
		last = st.Atim.Sec
	}
	return last
}

func scanTierRoot(
	ctx context.Context,
	cfg *config.Config,
	t config.TierConfig,
	fileHeat map[string]float64,
	dirHeat map[string]float64,
	clock idleClock,
	skipExt map[string]bool,
	nowUnix int64,
) ([]*InodeGroup, int) {
	if _, err := os.Stat(t.StorageRoot); err != nil {
		return nil, 0
	}

	byIno := make(map[uint64]*InodeGroup)
	var ordered []*InodeGroup
	fileCount := 0

	_ = filepath.WalkDir(t.StorageRoot, func(path string, d fs.DirEntry, err error) error {
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		if err != nil {
			return nil
		}
		name := d.Name()
		if d.IsDir() {
			if name == ".beeshome" || name == ".trash" || strings.HasPrefix(name, ".Trash-") {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		if strings.HasPrefix(name, ".g33k-tmp-") || strings.HasPrefix(name, ".") {
			return nil
		}
		if skipExt[strings.ToLower(filepath.Ext(name))] {
			return nil
		}

		info, err := d.Info()
		if err != nil {
			return nil
		}
		st, ok := info.Sys().(*syscall.Stat_t)
		if !ok {
			return nil
		}

		rel, err := filepath.Rel(t.StorageRoot, path)
		if err != nil {
			return nil
		}
		relSlash := filepath.ToSlash(rel)
		relDir := filepath.ToSlash(filepath.Dir(relSlash))
		fileCount++

		fHeat := fileHeat[relSlash]
		dHeat := dirHeat[relDir]
		minR, maxR, ruleName := cfg.AllowedRankRange(relSlash, info.Size())

		lastTouch := clock.lastTouch(relSlash, st)
		idleDays := 0.0
		if nowUnix > lastTouch {
			idleDays = float64(nowUnix-lastTouch) / 86400.0
		}

		if existing, found := byIno[st.Ino]; found && st.Ino != 0 {
			existing.RelPaths = append(existing.RelPaths, relSlash)
			if fHeat > existing.HeatScore {
				existing.HeatScore = fHeat
			}
			if dHeat > existing.DirHeat {
				existing.DirHeat = dHeat
			}
			if idleDays < existing.IdleDays {
				existing.IdleDays = idleDays
			}
			if minR > existing.MinRank {
				existing.MinRank = minR
			}
			if maxR < existing.MaxRank {
				existing.MaxRank = maxR
				existing.MatchedRule = ruleName
			}
			return nil
		}

		grp := &InodeGroup{
			TierID:      t.ID,
			TierRank:    t.Rank,
			Dev:         st.Dev,
			Ino:         st.Ino,
			Nlink:       st.Nlink,
			Size:        info.Size(),
			AtimeSec:    st.Atim.Sec,
			AtimeNsec:   st.Atim.Nsec,
			MtimeSec:    st.Mtim.Sec,
			MtimeNsec:   st.Mtim.Nsec,
			Mode:        uint32(info.Mode().Perm()),
			Uid:         st.Uid,
			Gid:         st.Gid,
			RelPaths:    []string{relSlash},
			HeatScore:   fHeat,
			DirHeat:     dHeat,
			IdleDays:    idleDays,
			MinRank:     minR,
			MaxRank:     maxR,
			MatchedRule: ruleName,
		}
		if st.Ino != 0 {
			byIno[st.Ino] = grp
		}
		ordered = append(ordered, grp)
		return nil
	})

	return ordered, fileCount
}
