package mover

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/planner"
	"github.com/PBXg33k/g33k-storage/internal/store"
)

// StaleSourceError means a planned move no longer matches its source, so it was skipped before anything was
// copied. A plan is hours old by the time its last moves start (and a stored backlog older still): files are
// deleted, rewritten, hardlinked, read again or fall under a changed rule meanwhile. The next plan sees the
// file as it is now.
type StaleSourceError struct {
	Path   string
	Reason string
}

func (e *StaleSourceError) Error() string {
	return fmt.Sprintf("source changed since the plan (%s): %s", e.Reason, e.Path)
}

func isStale(err error) bool {
	var se *StaleSourceError
	return errors.As(err, &se)
}

// recheckSource checks op against its source right before the copy, and returns a *StaleSourceError when the
// planner would no longer plan it:
//   - every path of the group still exists as the same regular file (inode, size, mtime) with the same
//     link count. A new hardlink would be left behind on the source and split the file in two;
//   - the rules (as configured now) still allow the destination rank, or the move at least brings the file
//     closer to its allowed ranks;
//   - a normal demotion's file has not been read since the plan: its heat is still below
//     promote_score_threshold, and it is still idle for min_demote_idle_days (counted per mover.idle_source).
//     Emergency (min_free_bytes) demotions skip the idle check, as in the planner.
//
// st may be nil (no heat checks then). Other errors (a source that cannot be stat'ed for another reason) are
// returned as they are and fail the move.
func recheckSource(cfg *config.Config, st *store.Store, srcTier, dstTier config.TierConfig, op planner.MoveOp, nowUnix int64) error {
	g := &op.Group
	stale := func(rel, reason string) error {
		return &StaleSourceError{Path: filepath.Join(srcTier.StorageRoot, filepath.FromSlash(rel)), Reason: reason}
	}

	var freshAtime int64
	minR, maxR := -1, -1
	for i, rel := range g.RelPaths {
		info, err := os.Lstat(filepath.Join(srcTier.StorageRoot, filepath.FromSlash(rel)))
		if err != nil {
			if os.IsNotExist(err) {
				return stale(rel, "gone")
			}
			return fmt.Errorf("stat source: %w", err)
		}
		sys, ok := info.Sys().(*syscall.Stat_t)
		if !ok || !info.Mode().IsRegular() {
			return stale(rel, "not a regular file")
		}
		// Inode, not device: a FUSE or NFS remount gives the tier a new device number, and that must not make
		// every remaining move off it stale.
		if g.Ino != 0 && sys.Ino != g.Ino {
			return stale(rel, "replaced by another file")
		}
		if info.Size() != g.Size || sys.Mtim.Sec != g.MtimeSec || sys.Mtim.Nsec != g.MtimeNsec {
			return stale(rel, "modified")
		}
		if g.Nlink != 0 && sys.Nlink != g.Nlink {
			return stale(rel, fmt.Sprintf("link count %d, planned with %d", sys.Nlink, g.Nlink))
		}
		if i == 0 {
			freshAtime = sys.Atim.Sec
		}
		lo, hi, _ := cfg.AllowedRankRange(rel, g.Size)
		if i == 0 || lo > minR {
			minR = lo
		}
		if i == 0 || hi < maxR {
			maxR = hi
		}
	}
	if len(g.RelPaths) > 0 && !rankMoveAllowed(srcTier.Rank, dstTier.Rank, minR, maxR) {
		return stale(g.RelPaths[0], fmt.Sprintf("rules now allow ranks %d-%d", minR, maxR))
	}

	if op.Kind != planner.ActionDemote || op.Emergency {
		return nil
	}
	now := nowUnix
	lastTouch := g.MtimeSec
	heatIdle := cfg.Mover.IdleSource == config.IdleSourceHeat
	if !heatIdle && freshAtime > lastTouch {
		lastTouch = freshAtime
	}
	if st != nil {
		for _, rel := range g.RelPaths {
			score, lastRead, err := st.FileHeat(rel, now, cfg.Heat.HalfLifeHours)
			if err != nil {
				continue // the heat DB is advisory here; the planner already checked it
			}
			if cfg.Heat.PromoteScoreThreshold > 0 && score >= cfg.Heat.PromoteScoreThreshold {
				return stale(rel, fmt.Sprintf("read since the plan, heat %.2f", score))
			}
			if heatIdle && lastRead > lastTouch {
				lastTouch = lastRead
			}
		}
	}
	if minIdle := cfg.Mover.MinDemoteIdleDays[srcTier.Rank]; minIdle > 0 && now > 0 {
		idleDays := float64(now-lastTouch) / 86400.0
		if idleDays < minIdle {
			return stale(g.RelPaths[0], fmt.Sprintf("idle %.1fd < %.0fd, read since the plan", idleDays, minIdle))
		}
	}
	return nil
}

// rankMoveAllowed reports whether a move from srcRank to dstRank is still fine under the allowed ranks
// [minR, maxR]: it lands inside them, or it brings the file closer to them than it is now (a promotion off a slow
// tier that stops short of the allowed ranks because they are full, for example).
func rankMoveAllowed(srcRank, dstRank, minR, maxR int) bool {
	dist := func(r int) int {
		switch {
		case r < minR:
			return minR - r
		case r > maxR:
			return r - maxR
		}
		return 0
	}
	d := dist(dstRank)
	return d == 0 || d < dist(srcRank)
}
