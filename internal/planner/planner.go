package planner

import (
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
)

type ActionKind string

const (
	ActionPromote    ActionKind = "promote"
	ActionPolicyMove ActionKind = "policy-align"
	ActionDemote     ActionKind = "demote"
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
}

type Plan struct {
	GeneratedAt   time.Time         `json:"generated_at"`
	Tiers         []TierSnapshot    `json:"tiers"`
	DegradedTiers []string          `json:"degraded_tiers,omitempty"`
	Moves         []MoveOp          `json:"moves"`
	Shadows       []ShadowDuplicate `json:"shadow_duplicates"`
	TotalBytes    uint64            `json:"total_bytes"`
}

type InspectMountFunc func(mountPoint string, fsType string) (btrfs.Usage, error)

func BuildPlan(cfg *config.Config, st *store.Store) (*Plan, error) {
	return BuildPlanWithInspector(cfg, st, btrfs.InspectMount)
}

func BuildPlanWithInspector(cfg *config.Config, st *store.Store, inspect InspectMountFunc) (*Plan, error) {
	now := time.Now()
	nowUnix := now.Unix()

	var fileHeat, dirHeat map[string]float64
	var heatSnap *store.HeatSnapshot
	if st != nil {
		var err error
		heatSnap, err = st.LoadHeatSnapshot(nowUnix, cfg.Heat.HalfLifeHours)
		if err != nil {
			return nil, fmt.Errorf("load heat snapshot: %w", err)
		}
		fileHeat = heatSnap.FileHeat
		dirHeat = heatSnap.DirHeat
	}

	skipExt := make(map[string]bool, len(cfg.Mover.SkipExtensions))
	for _, e := range cfg.Mover.SkipExtensions {
		skipExt[strings.ToLower(e)] = true
	}

	snapshots := make([]TierSnapshot, len(cfg.Tiers))
	tierGroups := make([][]*InodeGroup, len(cfg.Tiers))

	var wg sync.WaitGroup
	for idx, tier := range cfg.Tiers {
		wg.Add(1)
		go func(i int, t config.TierConfig) {
			defer wg.Done()
			snap := TierSnapshot{Tier: t}
			if t.RequiresMountPoint() {
				if err := btrfs.VerifyMountPoint(t.MountPoint); err != nil {
					snap.Missing = true
					snapshots[i] = snap
					return
				}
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

			groups, fileCount := scanTierRoot(cfg, t, fileHeat, dirHeat, skipExt, nowUnix)
			snap.FileCount = fileCount
			snapshots[i] = snap
			tierGroups[i] = groups
		}(idx, tier)
	}
	wg.Wait()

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
	var totalPlanned uint64
	var moves []MoveOp
	plannedGroup := make(map[string]bool) // "tierID:ino"

	var degradedTiers []string
	for _, s := range snapshots {
		if s.DegradedReadOnly {
			degradedTiers = append(degradedTiers, s.Tier.ID)
		}
	}

	canAccept := func(dstIdx int, bytes uint64) bool {
		ds := &snapshots[dstIdx]
		if ds.Missing || ds.Tier.ReadOnly || ds.DegradedReadOnly || ds.Usage.TotalBytes == 0 {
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
		return newPct <= ds.Tier.HighWatermarkPct
	}

	findWritableDestAtRank := func(targetRank int, bytes uint64) (int, bool) {
		for i, t := range cfg.Tiers {
			if t.Rank == targetRank && !t.ReadOnly && canAccept(i, bytes) {
				return i, true
			}
		}
		return -1, false
	}

	commitMove := func(kind ActionKind, reason string, srcIdx, dstIdx int, g *InodeGroup) bool {
		sz := uint64(g.Size)
		if maxRunBytes > 0 && totalPlanned+sz > maxRunBytes {
			return false
		}
		key := fmt.Sprintf("%s:%d", g.TierID, g.Ino)
		if plannedGroup[key] {
			return false
		}
		// Skip moving if any path is currently shadowed across tiers (avoid clobbering until deduplicated)
		for _, rp := range g.RelPaths {
			if shadowSet[rp] {
				return false
			}
		}
		plannedGroup[key] = true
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

	isRecentlyModified := func(g *InodeGroup) bool {
		return (nowUnix - g.MtimeSec) < minAgeSec
	}

	// Pass 1: Policy Alignment (skip degraded/RO source tiers since source unlink would fail with EROFS)
	for srcIdx, groups := range tierGroups {
		srcTier := cfg.Tiers[srcIdx]
		if srcTier.ReadOnly || snapshots[srcIdx].DegradedReadOnly {
			continue
		}
		for _, g := range groups {
			if isRecentlyModified(g) {
				continue
			}
			if srcTier.Rank > g.MaxRank {
				// Needs upward policy move into [g.MinRank .. g.MaxRank]
				for r := g.MaxRank; r >= g.MinRank; r-- {
					if dstIdx, ok := findWritableDestAtRank(r, uint64(g.Size)); ok {
						commitMove(ActionPolicyMove, fmt.Sprintf("rule %q caps max_tier_rank=%d", g.MatchedRule, g.MaxRank), srcIdx, dstIdx, g)
						break
					}
				}
			} else if srcTier.Rank < g.MinRank {
				// Needs downward policy move into [g.MinRank .. g.MaxRank]
				for r := g.MinRank; r <= g.MaxRank; r++ {
					if dstIdx, ok := findWritableDestAtRank(r, uint64(g.Size)); ok {
						commitMove(ActionPolicyMove, fmt.Sprintf("rule %q sets min_tier_rank=%d", g.MatchedRule, g.MinRank), srcIdx, dstIdx, g)
						break
					}
				}
			}
		}
	}

	// Pass 2: Waterfall Demotions FIRST (frees physical space on fast tiers down to LowWatermarkPct before promotions write into them)
	tierOrder := make([]int, len(cfg.Tiers))
	for i := range tierOrder {
		tierOrder[i] = i
	}
	sort.Slice(tierOrder, func(i, j int) bool { return cfg.Tiers[tierOrder[i]].Rank < cfg.Tiers[tierOrder[j]].Rank })

	for _, srcIdx := range tierOrder {
		snap := &snapshots[srcIdx]
		if snap.Missing || snap.Tier.ReadOnly || snap.DegradedReadOnly || snap.Usage.TotalBytes == 0 {
			continue
		}
		belowMinFree := func() bool {
			if snap.Tier.MinFreeBytesParsed == 0 {
				return false
			}
			if snap.ProjectedUsed >= snap.Usage.TotalBytes {
				return true
			}
			free := snap.Usage.TotalBytes - snap.ProjectedUsed
			return free < snap.Tier.MinFreeBytesParsed
		}
		needsDemote := func() bool {
			if belowMinFree() {
				return true
			}
			pct := (float64(snap.ProjectedUsed) / float64(snap.Usage.TotalBytes)) * 100.0
			return pct > snap.Tier.HighWatermarkPct
		}
		reachedLowTarget := func() bool {
			if belowMinFree() {
				return false
			}
			pct := (float64(snap.ProjectedUsed) / float64(snap.Usage.TotalBytes)) * 100.0
			return pct <= snap.Tier.LowWatermarkPct
		}
		if !needsDemote() {
			continue
		}

		minIdle := cfg.Mover.MinDemoteIdleDays[snap.Tier.Rank]
		var normalCandidates []*InodeGroup
		var emergencyCandidates []*InodeGroup
		for _, g := range tierGroups[srcIdx] {
			if isRecentlyModified(g) {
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
				normalCandidates = append(normalCandidates, g)
			} else {
				emergencyCandidates = append(emergencyCandidates, g)
			}
		}

		sort.Slice(normalCandidates, func(i, j int) bool {
			return coldEvictionScore(normalCandidates[i]) > coldEvictionScore(normalCandidates[j])
		})

		for _, g := range normalCandidates {
			if reachedLowTarget() {
				break
			}
			for dstRank := snap.Tier.Rank + 1; dstRank <= g.MaxRank; dstRank++ {
				if dstIdx, ok := findWritableDestAtRank(dstRank, uint64(g.Size)); ok {
					reason := fmt.Sprintf("tier %s above watermark; idle %.1fd, heat %.2f", snap.Tier.ID, g.IdleDays, g.HeatScore)
					commitMove(ActionDemote, reason, srcIdx, dstIdx, g)
					break
				}
			}
		}

		// Emergency min_free_bytes age bypass: if free space is STILL below min_free_bytes after exhausting
		// aged files, bypass min_demote_idle_days just enough to restore the min_free_bytes floor.
		if belowMinFree() && len(emergencyCandidates) > 0 {
			sort.Slice(emergencyCandidates, func(i, j int) bool {
				return coldEvictionScore(emergencyCandidates[i]) > coldEvictionScore(emergencyCandidates[j])
			})
			for _, g := range emergencyCandidates {
				if !belowMinFree() {
					break
				}
				for dstRank := snap.Tier.Rank + 1; dstRank <= g.MaxRank; dstRank++ {
					if dstIdx, ok := findWritableDestAtRank(dstRank, uint64(g.Size)); ok {
						reason := fmt.Sprintf("tier %s below min_free_bytes (age bypass); idle %.1fd, heat %.2f", snap.Tier.ID, g.IdleDays, g.HeatScore)
						commitMove(ActionDemote, reason, srcIdx, dstIdx, g)
						break
					}
				}
			}
		}
	}

	// Build sliding lookahead pre-stage set across active binge folders:
	// For each folder with DirHeat >= PrestageSeasonThreshold, find the most recently read file (cursor)
	// and select at most the next `PrestageLookaheadCount` unread files sorting after `cursor` across ALL tiers.
	// Counting across all tiers ensures episodes already promoted on an earlier run count toward the buffer,
	// preventing runaway S3 downloads if the user pauses watching.
	prestageSet := computeSlidingPrestageSet(cfg, tierGroups, heatSnap)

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
		for r := p.target; r < cfg.Tiers[p.srcIdx].Rank; r++ {
			if dstIdx, ok := findWritableDestAtRank(r, uint64(p.g.Size)); ok {
				commitMove(ActionPromote, p.reason, p.srcIdx, dstIdx, p.g)
				break
			}
		}
	}

	for i := range snapshots {
		if snapshots[i].Usage.TotalBytes > 0 {
			snapshots[i].ProjectedUsedPct = (float64(snapshots[i].ProjectedUsed) / float64(snapshots[i].Usage.TotalBytes)) * 100.0
		}
	}

	_ = tierIdxByID
	return &Plan{
		GeneratedAt:   now,
		Tiers:         snapshots,
		DegradedTiers: degradedTiers,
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

func scanTierRoot(
	cfg *config.Config,
	t config.TierConfig,
	fileHeat map[string]float64,
	dirHeat map[string]float64,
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

		lastTouch := st.Mtim.Sec
		if st.Atim.Sec > lastTouch {
			lastTouch = st.Atim.Sec
		}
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
