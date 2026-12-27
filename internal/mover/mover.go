package mover

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/events"
	"github.com/PBXg33k/g33k-storage/internal/planner"
	"github.com/PBXg33k/g33k-storage/internal/store"
	"github.com/PBXg33k/g33k-storage/internal/tiercheck"
	"github.com/dustin/go-humanize"
	"golang.org/x/sys/unix"
	"lukechampine.com/blake3"
)

type devIno struct {
	dev uint64
	ino uint64
}

type Summary struct {
	Attempted    int
	Succeeded    int
	SkippedOpen  int
	SkippedOther int
	// SkippedStale (included in SkippedOther) counts moves skipped because the source no longer matched the
	// plan (see StaleSourceError).
	SkippedStale    int
	Failed          int
	BytesMoved      uint64
	PeakConcurrency int
	Drained         bool // stopped between moves because a drain was requested
	// TimeCapped means the run reached Options.MaxDuration with planned moves left, finished the moves in
	// progress and started no more.
	TimeCapped bool
}

type Options struct {
	DryRun bool
	// Drain, once closed, finishes moves in progress and starts no more. Unlike cancelling ctx it
	// is not an error.
	Drain <-chan struct{}
	// Events records every move. May be nil; dry runs record nothing.
	Events *events.Emitter
	// MaxConcurrent overrides cfg.Mover.MaxConcurrentMoves when > 0.
	MaxConcurrent int
	// BeforeMove, when non-nil, runs inside each worker right before copying op (used by tests to synchronize).
	BeforeMove func(ctx context.Context, op planner.MoveOp)
	// VerifyTier checks that a tier can be used before each move. nil means tiercheck.Verify.
	VerifyTier func(config.TierConfig) error
	// TierRetryAfter is how long moves to or from a tier that failed its check are skipped before one move may
	// probe it again. 0 means DefaultTierRetryAfter.
	TierRetryAfter time.Duration
	// MaxDuration, when > 0, ends the run like a drain once Execute has run this long: moves in progress
	// finish, no more start, and Summary.TimeCapped is set if planned moves were left. It is not an error.
	MaxDuration time.Duration
	// UsageRefreshEvery is how often the usage of the run's destination tiers is read again while moving, the
	// first time when the first move is about to start. 0 means DefaultUsageRefreshEvery, < 0 never. Dry runs
	// never refresh.
	UsageRefreshEvery time.Duration
	// InspectMount reads a tier's usage for that refresh. nil means btrfs.InspectMount, as the planner uses.
	InspectMount func(mountPoint, fsType string) (btrfs.Usage, error)
}

// DefaultUsageRefreshEvery is how often a run reads its destination tiers' usage again. The plan's usage is
// from before the scan, which takes up to an hour, and a run then moves for hours: deletions and new files
// change the free space meanwhile.
const DefaultUsageRefreshEvery = 5 * time.Minute

// usageRefreshTimeout bounds one refresh. A tier that has not answered keeps its last usage, and is not asked
// again until that call returns.
const usageRefreshTimeout = 15 * time.Second

// moveProgress is what a move in progress has done so far that a usage refresh can already see on disk.
type moveProgress struct {
	written        atomic.Int64 // bytes in the destination temp file or, after the rename, the destination file
	removingSource atomic.Bool  // set right before the source paths are removed
}

// refreshedLiveUsed turns a tier's fresh used bytes into the accounting's liveUsed, so that liveUsed plus the
// tier's in-flight reservations (the full size of each move into it) stays the tier's usage once those moves
// are done, and finishing a move (+size on the destination, -size on the source) keeps it right:
//   - written: bytes the moves in progress into the tier have already written. statfs counts them and their
//     reservation counts them again, so they are taken off.
//   - removedPending: sizes of moves out of the tier that are removing their source but have not been
//     handled yet. statfs may no longer count them, and handling will take them off again, so they are added.
func refreshedLiveUsed(statUsed, written, removedPending uint64) uint64 {
	if written > statUsed {
		statUsed = 0
	} else {
		statUsed -= written
	}
	return statUsed + removedPending
}

// DefaultTierRetryAfter is how long the mover leaves a tier alone after it failed its check, for example an NFS
// tier while the network is down. Moves that would use it are skipped (and planned again next run) instead of each
// failing on its own probe.
const DefaultTierRetryAfter = time.Minute

// tierUnavailableError means a tier failed its check before a move touched it.
type tierUnavailableError struct {
	tierID string
	role   string // "source" or "destination"
	err    error
}

func (e *tierUnavailableError) Error() string {
	return fmt.Sprintf("%s tier %s unavailable: %v", e.role, e.tierID, e.err)
}

func (e *tierUnavailableError) Unwrap() error { return e.err }

var tmpSeq uint64

func Execute(ctx context.Context, cfg *config.Config, st *store.Store, plan *planner.Plan, dryRun bool) (*Summary, error) {
	return ExecuteWithOptions(ctx, cfg, st, plan, Options{DryRun: dryRun})
}

func ExecuteWithOptions(ctx context.Context, cfg *config.Config, st *store.Store, plan *planner.Plan, opts Options) (*Summary, error) {
	dryRun := opts.DryRun
	ev := opts.Events
	if dryRun {
		ev = nil
	}
	sum := &Summary{}
	if len(plan.Moves) == 0 {
		return sum, nil
	}
	draining := func() bool {
		select {
		case <-opts.Drain:
			return true
		default:
			return false
		}
	}
	var capC <-chan time.Time // the time cap; armed when the first move is about to be dispatched
	timeCapped := false
	reachedTimeCap := func() bool {
		if !timeCapped {
			select {
			case <-capC:
				timeCapped = true
				log.Printf("[mover] max_run_duration %s reached: finishing the moves in progress, starting no more", opts.MaxDuration)
			default:
			}
		}
		return timeCapped
	}
	if draining() {
		sum.Drained = true
		return sum, nil
	}

	if !dryRun {
		lockFile, err := acquireLock(cfg.LockPath)
		if err != nil {
			return nil, err
		}
		defer func() {
			_ = unix.Flock(int(lockFile.Fd()), unix.LOCK_UN)
			_ = lockFile.Close()
		}()
	}

	tiersByID := make(map[string]config.TierConfig, len(cfg.Tiers))
	for _, t := range cfg.Tiers {
		tiersByID[t.ID] = t
	}

	filteredOutTier := make(map[string]bool, len(plan.Tiers))
	targetExcludedTier := make(map[string]bool, len(plan.Tiers))
	for _, s := range plan.Tiers {
		if s.FilteredOut {
			filteredOutTier[s.Tier.ID] = true
			targetExcludedTier[s.Tier.ID] = true
		} else if s.TargetExcluded {
			targetExcludedTier[s.Tier.ID] = true
		}
	}

	if !dryRun {
		sweepStaleTempFiles(plan, targetExcludedTier)
	}

	openSet := scanOpenInodes()

	var pausedBees []string
	if !dryRun && cfg.Mover.PauseBeesDuringMove {
		skipBees := make(map[string]bool, len(cfg.Tiers))
		touched := make(map[string]bool, len(cfg.Tiers))
		for _, op := range plan.Moves {
			touched[op.SrcTierID] = true
			touched[op.DstTierID] = true
		}
		for _, t := range cfg.Tiers {
			if filteredOutTier[t.ID] || !touched[t.ID] {
				skipBees[t.ID] = true
			}
		}
		pausedBees = pauseActiveBees(cfg, skipBees)
		defer resumeBees(pausedBees)
	}

	maxWorkers := cfg.EffectiveMaxConcurrentMoves()
	if opts.MaxConcurrent > 0 {
		maxWorkers = opts.MaxConcurrent
	}
	if dryRun || maxWorkers < 1 {
		maxWorkers = 1
	}
	if maxWorkers > len(plan.Moves) {
		maxWorkers = len(plan.Moves)
	}

	verifyTier := opts.VerifyTier
	if verifyTier == nil {
		verifyTier = tiercheck.Verify
	}
	tierRetryAfter := opts.TierRetryAfter
	if tierRetryAfter <= 0 {
		tierRetryAfter = DefaultTierRetryAfter
	}
	// tierDownUntil holds the tiers that failed their check in this run, and when one move may probe them again.
	// tierDownSkips counts the moves skipped because of each.
	tierDownUntil := make(map[string]time.Time)
	tierDownSkips := make(map[string]int)
	defer func() {
		for id, n := range tierDownSkips {
			log.Printf("[mover] skipped %d move(s) because tier %s was unavailable; they are planned again next run", n, id)
		}
	}()
	// downTierOf returns the source or destination tier of op that is still in its retry wait, or "".
	downTierOf := func(op planner.MoveOp, now time.Time) string {
		for _, id := range []string{op.SrcTierID, op.DstTierID} {
			if until, down := tierDownUntil[id]; down && now.Before(until) {
				return id
			}
		}
		return ""
	}

	ioGroupOf := func(tierID string) string {
		if t, ok := tiersByID[tierID]; ok {
			return t.EffectiveIOGroup()
		}
		return tierID
	}

	type tierSpace struct {
		totalBytes       uint64
		minFreeBytes     uint64
		highWatermarkPct float64
		liveUsed         uint64
		inFlightIn       uint64
		unfreedDrain     uint64
	}
	spaceByID := make(map[string]*tierSpace, len(plan.Tiers))
	for _, s := range plan.Tiers {
		if !s.Missing && !s.FilteredOut && s.Usage.TotalBytes > 0 {
			spaceByID[s.Tier.ID] = &tierSpace{
				totalBytes:       s.Usage.TotalBytes,
				minFreeBytes:     s.Tier.MinFreeBytesParsed,
				highWatermarkPct: s.Tier.HighWatermarkPct,
				liveUsed:         s.Usage.UsedBytes,
			}
		}
	}
	moveBytes := func(op planner.MoveOp) uint64 {
		if op.Group.Size <= 0 {
			return 0
		}
		return uint64(op.Group.Size)
	}
	dstFitsNow := func(dstID string, sz uint64) (fits bool, tracked bool) {
		ts, ok := spaceByID[dstID]
		if !ok {
			return true, false
		}
		if sz == 0 {
			return true, true
		}
		newUsed := ts.liveUsed + ts.inFlightIn + sz
		if newUsed > ts.totalBytes {
			return false, true
		}
		if ts.minFreeBytes > 0 && ts.totalBytes-newUsed < ts.minFreeBytes {
			return false, true
		}
		newPct := (float64(newUsed) / float64(ts.totalBytes)) * 100.0
		return newPct <= ts.highWatermarkPct, true
	}
	recordUnfreedDrain := func(op planner.MoveOp) {
		if op.RescueReadOnly || op.Group.Size <= 0 {
			return
		}
		if ts, ok := spaceByID[op.SrcTierID]; ok {
			ts.unfreedDrain += uint64(op.Group.Size)
		}
	}

	refreshEvery := opts.UsageRefreshEvery
	if refreshEvery == 0 {
		refreshEvery = DefaultUsageRefreshEvery
	}
	inspectMount := opts.InspectMount
	if inspectMount == nil {
		inspectMount = btrfs.InspectMount
	}
	var refreshTiers []string // tracked destination tiers of this run
	{
		seen := make(map[string]bool)
		for _, op := range plan.Moves {
			if _, ok := spaceByID[op.DstTierID]; ok && !seen[op.DstTierID] {
				seen[op.DstTierID] = true
				refreshTiers = append(refreshTiers, op.DstTierID)
			}
		}
		sort.Strings(refreshTiers)
	}
	if dryRun || refreshEvery < 0 {
		refreshTiers = nil
	}
	var lastRefresh time.Time
	inspecting := make(map[string]chan struct{}) // closed when that tier's last inspect returned

	type queuedMove struct {
		idx int
	}
	type pairKey struct {
		src, dst string
	}
	type pairQueue struct {
		key   pairKey
		items []queuedMove
	}
	var queues []*pairQueue
	queueByPair := make(map[pairKey]*pairQueue)
	for i, op := range plan.Moves {
		k := pairKey{src: op.SrcTierID, dst: op.DstTierID}
		q, ok := queueByPair[k]
		if !ok {
			q = &pairQueue{key: k}
			queueByPair[k] = q
			queues = append(queues, q)
		}
		q.items = append(q.items, queuedMove{idx: i})
	}
	pendingCount := len(plan.Moves)

	type inFlightMove struct {
		idx      int
		op       planner.MoveOp
		progress *moveProgress
	}
	inFlight := make(map[int]inFlightMove, maxWorkers)

	// groupLock is an io_group's reader/writer state. A move between two groups reads one and writes the other:
	// a group takes up to max_concurrent_reads readers or up to max_concurrent_writes writers, never both, unless
	// it is full_duplex: then it takes both at once, each up to its own limit. A move within one group holds it
	// exclusively.
	type groupLock struct {
		readers   int
		writers   int
		exclusive bool
	}
	groupMaxReads := cfg.IOGroupMaxConcurrentReads()
	maxReadsOf := func(group string) int {
		if r := groupMaxReads[group]; r > 1 {
			return r
		}
		return 1
	}
	groupMaxWrites := cfg.IOGroupMaxConcurrentWrites()
	maxWritesOf := func(group string) int {
		if w := groupMaxWrites[group]; w > 1 {
			return w
		}
		return 1
	}
	groupDuplex := cfg.IOGroupFullDuplex()
	groupState := make(map[string]groupLock, len(cfg.Tiers))
	canReadGroup := func(group string) bool {
		st := groupState[group]
		return !st.exclusive && (st.writers == 0 || groupDuplex[group]) && st.readers < maxReadsOf(group)
	}
	canAcquireGroups := func(srcGroup, dstGroup string) bool {
		stSrc := groupState[srcGroup]
		if srcGroup == dstGroup {
			return !stSrc.exclusive && stSrc.writers == 0 && stSrc.readers == 0
		}
		if !canReadGroup(srcGroup) {
			return false
		}
		stDst := groupState[dstGroup]
		return !stDst.exclusive && (stDst.readers == 0 || groupDuplex[dstGroup]) && stDst.writers < maxWritesOf(dstGroup)
	}
	storeGroup := func(group string, st groupLock) {
		if !st.exclusive && st.readers == 0 && st.writers == 0 {
			delete(groupState, group)
		} else {
			groupState[group] = st
		}
	}
	acquireGroups := func(srcGroup, dstGroup string) {
		if srcGroup == dstGroup {
			st := groupState[srcGroup]
			st.exclusive = true
			storeGroup(srcGroup, st)
			return
		}
		stSrc := groupState[srcGroup]
		stSrc.readers++
		storeGroup(srcGroup, stSrc)

		stDst := groupState[dstGroup]
		stDst.writers++
		storeGroup(dstGroup, stDst)
	}
	releaseGroups := func(srcGroup, dstGroup string) {
		if srcGroup == dstGroup {
			st := groupState[srcGroup]
			st.exclusive = false
			storeGroup(srcGroup, st)
			return
		}
		stSrc := groupState[srcGroup]
		if stSrc.readers > 0 {
			stSrc.readers--
		}
		storeGroup(srcGroup, stSrc)

		stDst := groupState[dstGroup]
		if stDst.writers > 0 {
			stDst.writers--
		}
		storeGroup(dstGroup, stDst)
	}

	// Parallel writers into one tier must never target the same path: the second rename would replace the
	// first file, and the first move would then delete its source. A move whose destination path is already
	// in flight waits; once that move finishes, it fails on the existing destination as it always has.
	type dstPathKey struct {
		tierID, rel string
	}
	inFlightDst := make(map[dstPathKey]int)
	dstPathsBusy := func(op planner.MoveOp) bool {
		for _, rel := range op.Group.RelPaths {
			if inFlightDst[dstPathKey{op.DstTierID, rel}] > 0 {
				return true
			}
		}
		return false
	}
	markDstPaths := func(op planner.MoveOp, delta int) {
		for _, rel := range op.Group.RelPaths {
			k := dstPathKey{op.DstTierID, rel}
			if n := inFlightDst[k] + delta; n > 0 {
				inFlightDst[k] = n
			} else {
				delete(inFlightDst, k)
			}
		}
	}

	hasEarlierUnfinishedDrain := func(candidateIdx int, tierID string) bool {
		for _, w := range inFlight {
			if w.idx < candidateIdx && w.op.SrcTierID == tierID && !w.op.RescueReadOnly && w.op.Group.Size > 0 {
				return true
			}
		}
		for _, q := range queues {
			if q.key.src != tierID || len(q.items) == 0 {
				continue
			}
			for _, m := range q.items {
				if m.idx >= candidateIdx {
					break
				}
				op := plan.Moves[m.idx]
				if !op.RescueReadOnly && op.Group.Size > 0 {
					return true
				}
			}
		}
		return false
	}

	// refreshUsage reads the usage of refreshTiers again and resets their liveUsed (see refreshedLiveUsed). It runs
	// on this goroutine, so no move is handled while it waits; the moves keep copying.
	refreshUsage := func() {
		// Read written before and after statfs and keep the smaller: a move may grow its temp file meanwhile
		// (statfs then sees less of it) or a failed move may delete it (statfs then sees none of it).
		writtenTo := func() map[string]uint64 {
			m := make(map[string]uint64, len(refreshTiers))
			for _, w := range inFlight {
				if n := w.progress.written.Load(); n > 0 {
					m[w.op.DstTierID] += uint64(n)
				}
			}
			return m
		}
		writtenBefore := writtenTo()
		type usageResult struct {
			id  string
			u   btrfs.Usage
			err error
		}
		results := make(chan usageResult, len(refreshTiers))
		launched := 0
		for _, id := range refreshTiers {
			if done, ok := inspecting[id]; ok {
				select {
				case <-done:
				default:
					continue // still waiting for the previous call
				}
			}
			t := tiersByID[id]
			done := make(chan struct{})
			inspecting[id] = done
			launched++
			go func() {
				defer close(done)
				var u btrfs.Usage
				var err error
				if t.IsNetwork() {
					// Probe first: statfs on a hung NFS mount would block for good.
					err = verifyTier(t)
				}
				if err == nil {
					u, err = inspectMount(t.MountPoint, t.FSType)
				}
				results <- usageResult{id: t.ID, u: u, err: err}
			}()
		}
		timeout := time.NewTimer(usageRefreshTimeout)
		defer timeout.Stop()
		for got := 0; got < launched; got++ {
			var r usageResult
			select {
			case r = <-results:
			case <-timeout.C:
				log.Printf("[mover] usage refresh: %d tier(s) did not answer within %s, keeping their last usage", launched-got, usageRefreshTimeout)
				return
			case <-ctx.Done():
				return
			}
			ts := spaceByID[r.id]
			if r.err != nil || r.u.TotalBytes == 0 {
				log.Printf("[mover] usage refresh: tier %s: keeping its last usage (%v)", r.id, r.err)
				continue
			}
			// Read after statfs returned: a move that flagged its source removal before then is counted, also
			// if the removal itself came after statfs (conservative).
			var removedPending uint64
			for _, w := range inFlight {
				if w.op.SrcTierID == r.id && !w.op.RescueReadOnly && w.progress.removingSource.Load() {
					removedPending += moveBytes(w.op)
				}
			}
			written := min(writtenBefore[r.id], writtenTo()[r.id])
			old := ts.liveUsed
			ts.liveUsed = refreshedLiveUsed(r.u.UsedBytes, written, removedPending)
			ts.totalBytes = r.u.TotalBytes
			if diff := int64(ts.liveUsed) - int64(old); diff >= 1<<30 || diff <= -(1<<30) {
				log.Printf("[mover] usage refresh: tier %s used %s -> %s (%.1f%%)", r.id,
					humanize.IBytes(old), humanize.IBytes(ts.liveUsed), float64(ts.liveUsed)*100/float64(ts.totalBytes))
			}
		}
	}

	var bufPool [][]byte
	takeBuf := func() []byte {
		if n := len(bufPool); n > 0 {
			b := bufPool[n-1]
			bufPool = bufPool[:n-1]
			return b
		}
		return make([]byte, 4*1024*1024) // 4 MiB streaming buffer per active worker
	}
	putBuf := func(b []byte) {
		bufPool = append(bufPool, b)
	}

	type moveResult struct {
		idx        int
		op         planner.MoveOp
		srcGroup   string
		dstGroup   string
		buf        []byte
		digestHex  string
		durationMS int64
		err        error
	}
	doneCh := make(chan moveResult, maxWorkers)
	activeWorkers := 0
	stopDispatch := false
	canceledRun := false

	handleResult := func(res moveResult) {
		activeWorkers--
		delete(inFlight, res.idx)
		releaseGroups(res.srcGroup, res.dstGroup)
		markDstPaths(res.op, -1)
		putBuf(res.buf)

		op := res.op
		sz := moveBytes(op)
		if ts, ok := spaceByID[op.DstTierID]; ok {
			if ts.inFlightIn >= sz {
				ts.inFlightIn -= sz
			} else {
				ts.inFlightIn = 0
			}
		}

		info := moveInfo(res.idx, op, tiersByID)
		if res.err != nil && ctx.Err() != nil && errors.Is(res.err, ctx.Err()) {
			log.Printf("[mover] stopped while copying %s (%s -> %s), source left in place", op.Group.RelPaths[0], op.SrcTierID, op.DstTierID)
			sum.SkippedOther++
			recordUnfreedDrain(op)
			ev.Emit(&events.MoveSkipped{MoveInfo: info, Skip: events.SkipStopped})
			canceledRun = true
			return
		}
		if res.err != nil && isStale(res.err) {
			log.Printf("[mover] SKIP %v (%s -> %s)", res.err, op.SrcTierID, op.DstTierID)
			sum.SkippedOther++
			sum.SkippedStale++
			recordUnfreedDrain(op)
			ev.Emit(&events.MoveSkipped{MoveInfo: info, Skip: events.SkipStale})
			// The tier checks passed before the recheck, so the tiers answer.
			for _, id := range []string{op.SrcTierID, op.DstTierID} {
				if _, down := tierDownUntil[id]; down {
					delete(tierDownUntil, id)
					log.Printf("[mover] tier %s answers again: resuming moves to and from it", id)
				}
			}
			return
		}
		if res.err != nil {
			log.Printf("[mover] ERROR moving %s (%s -> %s): %v", op.Group.RelPaths[0], op.SrcTierID, op.DstTierID, res.err)
			sum.Failed++
			recordUnfreedDrain(op)
			ev.Emit(&events.MoveFailed{MoveInfo: info, DurationMS: res.durationMS, Error: res.err.Error()})
			var tu *tierUnavailableError
			if errors.As(res.err, &tu) {
				if _, already := tierDownUntil[tu.tierID]; !already {
					log.Printf("[mover] tier %s unavailable: skipping moves to and from it, checking again every %s", tu.tierID, tierRetryAfter)
				}
				tierDownUntil[tu.tierID] = time.Now().Add(tierRetryAfter)
			}
			return
		}
		for _, id := range []string{op.SrcTierID, op.DstTierID} {
			if _, down := tierDownUntil[id]; down {
				delete(tierDownUntil, id)
				log.Printf("[mover] tier %s answers again: resuming moves to and from it", id)
			}
		}

		if ts, ok := spaceByID[op.DstTierID]; ok {
			ts.liveUsed += sz
		}
		if !op.RescueReadOnly {
			if ts, ok := spaceByID[op.SrcTierID]; ok {
				if ts.liveUsed >= sz {
					ts.liveUsed -= sz
				} else {
					ts.liveUsed = 0
				}
			}
		}

		sum.Succeeded++
		sum.BytesMoved += sz
		ev.Emit(&events.Move{MoveInfo: info, DurationMS: res.durationMS})

		if st != nil {
			for _, rp := range op.Group.RelPaths {
				if !op.RescueReadOnly {
					if err := st.DeleteHash(op.SrcTierID, rp); err != nil {
						log.Printf("[mover] state DB: delete hash %s: %v", rp, err)
					}
				}
				if res.digestHex != "" {
					mtimeNs := op.Group.MtimeSec*1e9 + op.Group.MtimeNsec
					if err := st.UpsertHash(store.HashRecord{
						TierID:  op.DstTierID,
						RelPath: rp,
						Size:    op.Group.Size,
						MtimeNs: mtimeNs,
						Blake3:  res.digestHex,
					}); err != nil {
						log.Printf("[mover] state DB: record hash %s: %v", rp, err)
					}
				}
				if err := st.RecordMove(string(op.Kind), rp, op.SrcTierID, op.DstTierID, op.Group.Size, res.digestHex); err != nil {
					log.Printf("[mover] state DB: record move %s: %v", rp, err)
				}
			}
		}

		log.Printf("[mover] OK %s %s -> %s (%s): %s",
			op.Kind, op.SrcTierID, op.DstTierID,
			humanize.IBytes(sz),
			strings.Join(op.Group.RelPaths, " + "))
	}

	type candidateKind uint8
	const (
		candBlocked candidateKind = iota
		candRunOrSkip
		candSkipNoSpace
	)
	spaceStatus := func(idx int, op planner.MoveOp) candidateKind {
		sz := moveBytes(op)
		if sz == 0 {
			return candRunOrSkip
		}
		fits, tracked := dstFitsNow(op.DstTierID, sz)
		if tracked {
			if fits {
				return candRunOrSkip
			}
			if hasEarlierUnfinishedDrain(idx, op.DstTierID) {
				return candBlocked
			}
			if spaceByID[op.DstTierID].unfreedDrain > 0 {
				return candSkipNoSpace
			}
			return candRunOrSkip
		}
		if hasEarlierUnfinishedDrain(idx, op.DstTierID) {
			return candBlocked
		}
		return candRunOrSkip
	}
	// hasReadyEarlierWriter prevents overlapping multi-reader streams on targetGroup from starving
	// an earlier-planned move that is otherwise ready to write into targetGroup once active readers finish.
	var hasReadyEarlierWriter func(candidateIdx int, targetGroup string) bool
	hasReadyEarlierWriter = func(candidateIdx int, targetGroup string) bool {
		// In a full_duplex group readers never hold up a writer, so there is nothing to fence.
		if groupState[targetGroup].readers == 0 || groupDuplex[targetGroup] {
			return false
		}
		for _, q := range queues {
			if len(q.items) == 0 {
				continue
			}
			wIdx := q.items[0].idx
			if wIdx >= candidateIdx {
				continue
			}
			wOp := plan.Moves[wIdx]
			if ioGroupOf(wOp.DstTierID) != targetGroup {
				continue
			}
			wSrcGroup := ioGroupOf(wOp.SrcTierID)
			if wSrcGroup != targetGroup && (!canReadGroup(wSrcGroup) || hasReadyEarlierWriter(wIdx, wSrcGroup)) {
				continue
			}
			if spaceStatus(wIdx, wOp) == candBlocked {
				continue
			}
			return true
		}
		return false
	}
	classifyHead := func(q *pairQueue) candidateKind {
		if len(q.items) == 0 {
			return candBlocked
		}
		idx := q.items[0].idx
		op := plan.Moves[idx]
		srcGroup := ioGroupOf(op.SrcTierID)
		dstGroup := ioGroupOf(op.DstTierID)
		if !canAcquireGroups(srcGroup, dstGroup) || dstPathsBusy(op) {
			return candBlocked
		}
		if srcGroup != dstGroup && hasReadyEarlierWriter(idx, srcGroup) {
			return candBlocked
		}
		return spaceStatus(idx, op)
	}

	// The time cap counts from here, after planning and the setup above (the open-file scan can take a while).
	if opts.MaxDuration > 0 {
		capTimer := time.NewTimer(opts.MaxDuration)
		defer capTimer.Stop()
		capC = capTimer.C
	}
	for pendingCount > 0 || activeWorkers > 0 {
		if !stopDispatch && pendingCount > 0 && activeWorkers < maxWorkers && len(refreshTiers) > 0 &&
			ctx.Err() == nil && time.Since(lastRefresh) >= refreshEvery {
			refreshUsage()
			lastRefresh = time.Now()
		}
		if !stopDispatch {
			for pendingCount > 0 && activeWorkers < maxWorkers {
				if ctx.Err() != nil {
					stopDispatch = true
					canceledRun = true
					break
				}
				if draining() {
					sum.Drained = true
					stopDispatch = true
					break
				}
				if reachedTimeCap() {
					sum.TimeCapped = true
					stopDispatch = true
					break
				}

				bestQ := -1
				bestIdx := len(plan.Moves)
				var bestKind candidateKind
				for qi, q := range queues {
					if len(q.items) == 0 || q.items[0].idx >= bestIdx {
						continue
					}
					if kind := classifyHead(q); kind != candBlocked {
						bestQ = qi
						bestIdx = q.items[0].idx
						bestKind = kind
					}
				}
				if bestQ < 0 {
					break
				}

				q := queues[bestQ]
				item := q.items[0]
				q.items = q.items[1:]
				pendingCount--

				op := plan.Moves[item.idx]
				sz := moveBytes(op)
				sum.Attempted++
				srcTier, okSrc := tiersByID[op.SrcTierID]
				dstTier, okDst := tiersByID[op.DstTierID]
				info := moveInfo(item.idx, op, tiersByID)

				if !okSrc || !okDst || dstTier.ReadOnly || filteredOutTier[op.SrcTierID] || targetExcludedTier[op.DstTierID] {
					sum.SkippedOther++
					recordUnfreedDrain(op)
					ev.Emit(&events.MoveSkipped{MoveInfo: info, Skip: events.SkipTierUnavailable})
					continue
				}
				if down := downTierOf(op, time.Now()); down != "" {
					sum.SkippedOther++
					tierDownSkips[down]++
					recordUnfreedDrain(op)
					ev.Emit(&events.MoveSkipped{MoveInfo: info, Skip: events.SkipTierUnavailable})
					continue
				}
				if bestKind == candSkipNoSpace {
					log.Printf("[mover] SKIP insufficient destination headroom (%s -> %s, %s): %s",
						op.SrcTierID, op.DstTierID, humanize.IBytes(sz), op.Group.RelPaths[0])
					sum.SkippedOther++
					recordUnfreedDrain(op)
					ev.Emit(&events.MoveSkipped{MoveInfo: info, Skip: events.SkipNoSpace})
					continue
				}
				if openSet[devIno{dev: op.Group.Dev, ino: op.Group.Ino}] {
					log.Printf("[mover] SKIP open file (%s -> %s): %s", op.SrcTierID, op.DstTierID, op.Group.RelPaths[0])
					sum.SkippedOpen++
					recordUnfreedDrain(op)
					ev.Emit(&events.MoveSkipped{MoveInfo: info, Skip: events.SkipOpen})
					continue
				}
				if dryRun {
					log.Printf("[mover] DRY-RUN %s (%s -> %s, %s): %s [%s]",
						op.Kind, op.SrcTierID, op.DstTierID,
						humanize.IBytes(sz),
						strings.Join(op.Group.RelPaths, " + "), op.Reason)
					if ts, ok := spaceByID[op.DstTierID]; ok {
						ts.liveUsed += sz
					}
					if !op.RescueReadOnly {
						if ts, ok := spaceByID[op.SrcTierID]; ok {
							if ts.liveUsed >= sz {
								ts.liveUsed -= sz
							} else {
								ts.liveUsed = 0
							}
						}
					}
					sum.Succeeded++
					sum.BytesMoved += sz
					if sum.PeakConcurrency < 1 {
						sum.PeakConcurrency = 1
					}
					continue
				}

				for _, id := range []string{op.SrcTierID, op.DstTierID} {
					if _, down := tierDownUntil[id]; down {
						// This move probes the tier again; the others wait for its result.
						tierDownUntil[id] = time.Now().Add(tierRetryAfter)
					}
				}

				srcGroup := ioGroupOf(op.SrcTierID)
				dstGroup := ioGroupOf(op.DstTierID)
				acquireGroups(srcGroup, dstGroup)
				markDstPaths(op, +1)
				if ts, ok := spaceByID[op.DstTierID]; ok {
					ts.inFlightIn += sz
				}
				progress := &moveProgress{}
				inFlight[item.idx] = inFlightMove{idx: item.idx, op: op, progress: progress}
				activeWorkers++
				if activeWorkers > sum.PeakConcurrency {
					sum.PeakConcurrency = activeWorkers
				}
				ev.Emit(&events.MoveStart{MoveInfo: info})
				buf := takeBuf()

				go func(idx int, op planner.MoveOp, srcTier, dstTier config.TierConfig, srcGroup, dstGroup string, buf []byte) {
					if opts.BeforeMove != nil {
						opts.BeforeMove(ctx, op)
					}
					started := time.Now()
					var digestHex string
					var err error
					if ctx.Err() != nil {
						err = ctx.Err()
					} else {
						digestHex, err = moveInodeGroup(ctx, cfg, st, srcTier, dstTier, op, buf, verifyTier, progress)
					}
					doneCh <- moveResult{
						idx:        idx,
						op:         op,
						srcGroup:   srcGroup,
						dstGroup:   dstGroup,
						buf:        buf,
						digestHex:  digestHex,
						durationMS: time.Since(started).Milliseconds(),
						err:        err,
					}
				}(item.idx, op, srcTier, dstTier, srcGroup, dstGroup, buf)
			}
		}

		if activeWorkers == 0 {
			break
		}

		if !stopDispatch {
			select {
			case res := <-doneCh:
				handleResult(res)
			case <-opts.Drain:
				if pendingCount > 0 {
					sum.Drained = true
				}
				stopDispatch = true
			case <-capC:
				timeCapped = true
				if pendingCount > 0 {
					log.Printf("[mover] max_run_duration %s reached: finishing the moves in progress, starting no more", opts.MaxDuration)
					sum.TimeCapped = true
				}
				stopDispatch = true
			case <-ctx.Done():
				if pendingCount > 0 {
					canceledRun = true
				}
				stopDispatch = true
			}
		} else {
			res := <-doneCh
			handleResult(res)
		}
	}

	if canceledRun && ctx.Err() != nil {
		return sum, ctx.Err()
	}
	return sum, nil
}

func moveInfo(idx int, op planner.MoveOp, tiers map[string]config.TierConfig) events.MoveInfo {
	rank := func(id string) int {
		if t, ok := tiers[id]; ok {
			return t.Rank
		}
		return -1
	}
	paths := make([]events.Path, len(op.Group.RelPaths))
	for i, p := range op.Group.RelPaths {
		paths[i] = events.Path(p)
	}
	return events.MoveInfo{
		Op: idx + 1, Kind: string(op.Kind), Reason: op.Reason, Rule: op.Group.MatchedRule,
		Src: op.SrcTierID, SrcRank: rank(op.SrcTierID), Dst: op.DstTierID, DstRank: rank(op.DstTierID),
		Size: op.Group.Size, Paths: paths, Rescue: op.RescueReadOnly,
	}
}

func moveInodeGroup(
	ctx context.Context,
	cfg *config.Config,
	st *store.Store,
	srcTier, dstTier config.TierConfig,
	op planner.MoveOp,
	buf []byte,
	verifyTier func(config.TierConfig) error,
	progress *moveProgress,
) (string, error) {
	if progress == nil {
		progress = &moveProgress{}
	}
	primaryRel := filepath.FromSlash(op.Group.RelPaths[0])
	if err := verifyTier(srcTier); err != nil {
		return "", &tierUnavailableError{tierID: srcTier.ID, role: "source", err: err}
	}
	if err := verifyTier(dstTier); err != nil {
		return "", &tierUnavailableError{tierID: dstTier.ID, role: "destination", err: err}
	}
	srcPrimary := filepath.Join(srcTier.StorageRoot, primaryRel)
	dstPrimary := filepath.Join(dstTier.StorageRoot, primaryRel)

	if err := recheckSource(cfg, st, srcTier, dstTier, op, time.Now().Unix()); err != nil {
		return "", err
	}

	// Guard: never overwrite an unexpected existing file on destination
	if _, err := os.Lstat(dstPrimary); err == nil {
		return "", fmt.Errorf("destination already exists: %s", dstPrimary)
	}

	srcInfoBefore, err := os.Lstat(srcPrimary)
	if err != nil {
		return "", fmt.Errorf("stat source: %w", err)
	}
	if !srcInfoBefore.Mode().IsRegular() {
		return "", fmt.Errorf("source not regular file: %s", srcPrimary)
	}

	if err := ensureParentDirs(srcTier.StorageRoot, dstTier.StorageRoot, primaryRel); err != nil {
		return "", fmt.Errorf("mkdir parents: %w", err)
	}

	seq := atomic.AddUint64(&tmpSeq, 1)
	tmpName := fmt.Sprintf(".g33k-tmp-%d-%d", os.Getpid(), seq)
	tmpPath := filepath.Join(filepath.Dir(dstPrimary), tmpName)

	srcFile, err := os.Open(srcPrimary)
	if err != nil {
		return "", fmt.Errorf("open source: %w", err)
	}
	defer srcFile.Close()

	dstFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, os.FileMode(op.Group.Mode))
	if err != nil {
		return "", fmt.Errorf("create temp %s: %w", tmpPath, err)
	}

	cleanupTmp := true
	defer func() {
		_ = dstFile.Close()
		if cleanupTmp {
			progress.written.Store(0) // before the removal, so a usage refresh never misses bytes still on disk
			_ = os.Remove(tmpPath)
		}
	}()

	hasher := blake3.New(32, nil)
	var written int64
	const fadviseWindow = 32 * 1024 * 1024
	var lastAdvise int64
	isRemoteJuiceFS := dstTier.FSType == "juicefs"

	for {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		default:
		}
		nr, rerr := srcFile.Read(buf)
		if nr > 0 {
			if cfg.Mover.VerifyBlake3 {
				_, _ = hasher.Write(buf[:nr])
			}
			nw, werr := dstFile.Write(buf[:nr])
			if werr != nil {
				return "", fmt.Errorf("write temp: %w", werr)
			}
			if nw != nr {
				return "", io.ErrShortWrite
			}
			written += int64(nw)
			progress.written.Store(written)
			if written-lastAdvise >= fadviseWindow {
				_ = unix.Fadvise(int(srcFile.Fd()), lastAdvise, written-lastAdvise, unix.FADV_DONTNEED)
				if !isRemoteJuiceFS {
					_ = unix.Fadvise(int(dstFile.Fd()), lastAdvise, written-lastAdvise, unix.FADV_DONTNEED)
				}
				lastAdvise = written
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return "", fmt.Errorf("read source: %w", rerr)
		}
	}

	// Verify source did not change while copying
	srcInfoAfter, err := srcFile.Stat()
	if err != nil {
		return "", fmt.Errorf("restat source: %w", err)
	}
	stAfter, ok := srcInfoAfter.Sys().(*syscall.Stat_t)
	if !ok || srcInfoAfter.Size() != written || stAfter.Mtim.Sec != op.Group.MtimeSec || stAfter.Mtim.Nsec != op.Group.MtimeNsec {
		return "", fmt.Errorf("source modified during copy (%s)", srcPrimary)
	}

	digestHex := ""
	if cfg.Mover.VerifyBlake3 {
		srcSum := hasher.Sum(nil)
		digestHex = hex.EncodeToString(srcSum)
	}

	// Best-effort ownership preservation (succeeds as root)
	_ = dstFile.Chown(int(op.Group.Uid), int(op.Group.Gid))
	_ = dstFile.Chmod(os.FileMode(op.Group.Mode))

	if err := dstFile.Sync(); err != nil {
		return "", fmt.Errorf("fsync temp: %w", err)
	}
	_ = unix.Fadvise(int(srcFile.Fd()), 0, 0, unix.FADV_DONTNEED)
	if !isRemoteJuiceFS {
		_ = unix.Fadvise(int(dstFile.Fd()), 0, 0, unix.FADV_DONTNEED)
	}
	if err := dstFile.Close(); err != nil {
		return "", fmt.Errorf("close temp: %w", err)
	}

	// Destination verification before atomic rename:
	// - Local/LAN block tiers: drop page cache and read back full BLAKE3 digest from disk.
	// - JuiceFS S3 tiers: Sync()+Close() synchronously commits authenticated S3 blocks + metadata;
	//   avoid re-downloading the entire file over WAN unless verify_blake3_remote is enabled.
	// - NFS tiers: Sync() returns only after the server committed the data (NFS COMMIT); the read-back is
	//   skipped when verify_blake3_nfs is false, and the size is checked instead.
	readBack := cfg.Mover.VerifyBlake3
	if isRemoteJuiceFS {
		readBack = readBack && cfg.Mover.VerifyBlake3Remote
	} else if dstTier.IsNetwork() {
		readBack = readBack && cfg.Mover.VerifyBlake3NFSEnabled()
	}
	if readBack {
		dstDigest, err := hashFile(tmpPath, buf)
		if err != nil {
			return "", fmt.Errorf("verify destination hash: %w", err)
		}
		if dstDigest != digestHex {
			return "", fmt.Errorf("BLAKE3 mismatch after copy: src=%s dst=%s", digestHex, dstDigest)
		}
	} else if isRemoteJuiceFS || dstTier.IsNetwork() {
		dstInfo, err := os.Lstat(tmpPath)
		if err != nil {
			return "", fmt.Errorf("stat committed temp %s: %w", tmpPath, err)
		}
		if dstInfo.Size() != written {
			return "", fmt.Errorf("destination size mismatch after close: wrote=%d got=%d", written, dstInfo.Size())
		}
	}

	// Restore exact timestamps on temp file prior to atomic rename
	ts := []unix.Timespec{
		{Sec: op.Group.AtimeSec, Nsec: op.Group.AtimeNsec},
		{Sec: op.Group.MtimeSec, Nsec: op.Group.MtimeNsec},
	}
	_ = unix.UtimesNanoAt(unix.AT_FDCWD, tmpPath, ts, unix.AT_SYMLINK_NOFOLLOW)

	if err := os.Rename(tmpPath, dstPrimary); err != nil {
		return "", fmt.Errorf("atomic rename %s -> %s: %w", tmpPath, dstPrimary, err)
	}
	cleanupTmp = false
	fsyncDir(filepath.Dir(dstPrimary))

	// Recreate any hardlink siblings on destination tier before removing sources
	var createdSiblings []string
	for _, sibSlash := range op.Group.RelPaths[1:] {
		sibRel := filepath.FromSlash(sibSlash)
		dstSib := filepath.Join(dstTier.StorageRoot, sibRel)
		if err := ensureParentDirs(srcTier.StorageRoot, dstTier.StorageRoot, sibRel); err != nil {
			progress.written.Store(0)
			rollbackDestinations(dstPrimary, createdSiblings)
			return "", fmt.Errorf("mkdir sibling parent: %w", err)
		}
		if err := os.Link(dstPrimary, dstSib); err != nil {
			progress.written.Store(0)
			rollbackDestinations(dstPrimary, createdSiblings)
			return "", fmt.Errorf("hardlink sibling %s -> %s: %w", dstPrimary, dstSib, err)
		}
		createdSiblings = append(createdSiblings, dstSib)
		fsyncDir(filepath.Dir(dstSib))
	}

	if op.RescueReadOnly {
		log.Printf("[mover] RESCUED hot file from read-only tier %s -> %s (shadowed source kept on RO tier until repaired): %s",
			op.SrcTierID, op.DstTierID, primaryRel)
		return digestHex, nil
	}

	// Remove source paths only after every destination link is safely synced
	progress.removingSource.Store(true)
	for _, rpSlash := range op.Group.RelPaths {
		srcP := filepath.Join(srcTier.StorageRoot, filepath.FromSlash(rpSlash))
		if err := os.Remove(srcP); err != nil && !os.IsNotExist(err) {
			log.Printf("[mover] warning: remove source %s after verified copy: %v", srcP, err)
		} else {
			pruneEmptyParents(srcTier.StorageRoot, filepath.Dir(srcP))
		}
	}

	return digestHex, nil
}

func hashFile(path string, buf []byte) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := blake3.New(32, nil)
	if _, err := io.CopyBuffer(h, f, buf); err != nil {
		return "", err
	}
	_ = unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED)
	return hex.EncodeToString(h.Sum(nil)), nil
}

func rollbackDestinations(primary string, siblings []string) {
	for _, s := range siblings {
		_ = os.Remove(s)
	}
	_ = os.Remove(primary)
}

func ensureParentDirs(srcRoot, dstRoot, relPath string) error {
	dirRel := filepath.Dir(relPath)
	if dirRel == "." || dirRel == "" {
		return os.MkdirAll(dstRoot, 0o755)
	}
	parts := strings.Split(dirRel, string(filepath.Separator))
	curSrc := srcRoot
	curDst := dstRoot
	if err := os.MkdirAll(curDst, 0o755); err != nil {
		return err
	}
	for _, p := range parts {
		if p == "" || p == "." {
			continue
		}
		curSrc = filepath.Join(curSrc, p)
		curDst = filepath.Join(curDst, p)
		if _, err := os.Stat(curDst); err == nil {
			continue
		}
		mode := os.FileMode(0o755)
		uid, gid := -1, -1
		if stInfo, err := os.Stat(curSrc); err == nil {
			mode = stInfo.Mode().Perm()
			if st, ok := stInfo.Sys().(*syscall.Stat_t); ok {
				uid = int(st.Uid)
				gid = int(st.Gid)
			}
		}
		if err := os.Mkdir(curDst, mode); err != nil && !os.IsExist(err) {
			return err
		}
		if uid >= 0 && gid >= 0 {
			_ = os.Chown(curDst, uid, gid)
		}
	}
	return nil
}

func pruneEmptyParents(stopRoot, dir string) {
	stopClean := filepath.Clean(stopRoot)
	cur := filepath.Clean(dir)
	for cur != stopClean && strings.HasPrefix(cur, stopClean+string(filepath.Separator)) {
		if err := os.Remove(cur); err != nil {
			return
		}
		cur = filepath.Dir(cur)
	}
}

func fsyncDir(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync()
	_ = d.Close()
}

func acquireLock(lockPath string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o755); err != nil {
		return nil, fmt.Errorf("mkdir lock dir: %w", err)
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open lock %s: %w", lockPath, err)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("another g33k-storage mover/bees task holds %s: %w", lockPath, err)
	}
	_ = f.Truncate(0)
	_, _ = fmt.Fprintf(f, "%d\n", os.Getpid())
	return f, nil
}

// staleTempAge is how old a mover temp file must be before a later run removes it as left over from a run that
// did not finish (a running move rewrites its temp file continuously).
const staleTempAge = 30 * time.Minute

// sweepStaleTempFiles removes the stale temp files the plan's scan found on the writable tiers of this run. It
// works from the plan's list instead of walking every tier again.
func sweepStaleTempFiles(plan *planner.Plan, skipTiers map[string]bool) {
	cutoff := time.Now().Add(-staleTempAge)
	for _, s := range plan.Tiers {
		t := s.Tier
		if len(s.TempFiles) == 0 || t.ReadOnly || skipTiers[t.ID] {
			continue
		}
		if err := tiercheck.Verify(t); err != nil {
			continue
		}
		for _, tf := range s.TempFiles {
			// Look again: the file may have gone or changed since the plan's scan.
			info, err := os.Lstat(tf.Path)
			if err != nil || !info.Mode().IsRegular() || !strings.HasPrefix(info.Name(), planner.TempFilePrefix) {
				continue
			}
			if info.ModTime().Before(cutoff) {
				log.Printf("[mover] sweeping stale temp file %s", tf.Path)
				_ = os.Remove(tf.Path)
			}
		}
	}
}

// scanOpenInodes walks /proc/[0-9]*/fd once to identify all currently open regular-file (dev, ino) pairs.
func scanOpenInodes() map[devIno]bool {
	open := make(map[devIno]bool, 512)
	selfPID := strconv.Itoa(os.Getpid())
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return open
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		pid := e.Name()
		if pid == selfPID || pid[0] < '0' || pid[0] > '9' {
			continue
		}
		fdDir := "/proc/" + pid + "/fd"
		fds, err := os.ReadDir(fdDir)
		if err != nil {
			continue
		}
		for _, fd := range fds {
			var st syscall.Stat_t
			if err := syscall.Stat(fdDir+"/"+fd.Name(), &st); err == nil {
				if (st.Mode & syscall.S_IFMT) == syscall.S_IFREG {
					open[devIno{dev: st.Dev, ino: st.Ino}] = true
				}
			}
		}
	}
	return open
}

func pauseActiveBees(cfg *config.Config, skipTiers map[string]bool) []string {
	var paused []string
	for _, t := range cfg.Tiers {
		if t.BeesUnit == "" || skipTiers[t.ID] {
			continue
		}
		if exec.Command("systemctl", "is-active", "--quiet", t.BeesUnit).Run() == nil {
			log.Printf("[mover] pausing %s while moving extents", t.BeesUnit)
			if err := exec.Command("systemctl", "stop", t.BeesUnit).Run(); err == nil {
				paused = append(paused, t.BeesUnit)
			}
		}
	}
	return paused
}

func resumeBees(units []string) {
	for _, u := range units {
		log.Printf("[mover] resuming %s", u)
		_ = exec.Command("systemctl", "start", u).Run()
	}
}
