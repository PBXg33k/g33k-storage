// Package tierstat inspects all tiers at once, without letting one that hangs hold up the others.
package tierstat

import (
	"errors"
	"fmt"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/tiercheck"
)

const DefaultTimeout = 10 * time.Second

// DetailTimeout limits the Btrfs detail step of Inspect. It is shorter than DefaultTimeout, so a busy tier still
// reports its statfs figures (state SLOW) instead of no answer.
const DetailTimeout = 6 * time.Second

type Tier struct {
	ID               string  `json:"id"`
	Rank             int     `json:"rank"`
	FSType           string  `json:"fs_type"`
	MergerFSMode     string  `json:"mergerfs_mode"`
	ReadOnly         bool    `json:"read_only"`
	State            string  `json:"state"`
	Error            string  `json:"error,omitempty"`
	Note             string  `json:"note,omitempty"` // why the state is SLOW; the figures are still valid
	TotalBytes       uint64  `json:"total_bytes"`
	UsedBytes        uint64  `json:"used_bytes"`
	FreeBytes        uint64  `json:"free_bytes"`
	UnallocatedBytes *uint64 `json:"unallocated_bytes,omitempty"` // Btrfs only
	SlackBytes       *uint64 `json:"slack_bytes,omitempty"`       // Btrfs only
	HighWatermarkPct float64 `json:"high_watermark_pct"`
	LowWatermarkPct  float64 `json:"low_watermark_pct"`
	MinFileSize      int64   `json:"min_file_size,omitempty"`
	MinFreeBytes     uint64  `json:"min_free_bytes,omitempty"`
	// AvailableBytes is how much the mover may still place on this tier, and AvailableLimit is what stops it there.
	// Nil if the tier could not be inspected, or if recorded before this field existed.
	AvailableBytes *uint64 `json:"available_bytes,omitempty"`
	AvailableLimit string  `json:"available_limit,omitempty"`

	Usage  btrfs.Usage       `json:"-"`
	Config config.TierConfig `json:"-"`
	Err    error             `json:"-"`
}

type InspectFunc func(t config.TierConfig) (btrfs.Usage, error)

func Inspect(t config.TierConfig) (btrfs.Usage, error) {
	if t.IsNetwork() {
		// Probe first: statfs on a hung NFS mount would block this goroutine for good.
		if err := tiercheck.Verify(t); err != nil {
			return btrfs.Usage{}, err
		}
	}
	return btrfs.InspectTierMountWithin(t.MountPoint, t.FSType, t.RequiresMountPoint(), DetailTimeout)
}

// Collect returns one entry per tier, in configuration order. A tier that does not answer within
// timeout gets state TIMEOUT. One whose Btrfs detail was cut short gets state SLOW, unless a more serious state applies.
func Collect(cfg *config.Config, inspect InspectFunc, timeout time.Duration) []Tier {
	type result struct {
		u   btrfs.Usage
		err error
	}
	chans := make([]chan result, len(cfg.Tiers))
	for i, t := range cfg.Tiers {
		chans[i] = make(chan result, 1)
		go func() {
			u, err := inspect(t)
			chans[i] <- result{u, err}
		}()
	}
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	expired := false
	out := make([]Tier, len(cfg.Tiers))
	for i, t := range cfg.Tiers {
		var r result
		answered := false
		if !expired {
			select {
			case r = <-chans[i]:
				answered = true
			case <-deadline.C:
				expired = true
			}
		}
		if expired && !answered {
			select { // may have answered while an earlier tier timed out
			case r = <-chans[i]:
				answered = true
			default:
			}
		}
		if !answered {
			r.err = errTimeout(timeout)
		}
		out[i] = build(t, r.u, r.err)
		if !answered {
			out[i].State = "TIMEOUT"
		}
	}
	return out
}

func errTimeout(d time.Duration) error { return fmt.Errorf("no answer within %s", d) }

func build(t config.TierConfig, u btrfs.Usage, err error) Tier {
	s := Tier{
		ID: t.ID, Rank: t.Rank, FSType: t.FSType, MergerFSMode: t.MergerFSMode, ReadOnly: t.ReadOnly,
		HighWatermarkPct: t.HighWatermarkPct, LowWatermarkPct: t.LowWatermarkPct, MinFileSize: t.MinFileSizeParsed,
		MinFreeBytes: t.MinFreeBytesParsed,
		State:        "OK", Usage: u, Config: t, Err: err,
	}
	if err != nil {
		s.Error = err.Error()
		s.State = "MISSING"
		if errors.Is(err, btrfs.ErrNotMountPoint) {
			s.State = "UNMOUNTED"
		}
		return s
	}
	s.TotalBytes, s.UsedBytes, s.FreeBytes = u.TotalBytes, u.UsedBytes, u.FreeBytes
	avail, limit := available(t, u)
	s.AvailableBytes, s.AvailableLimit = &avail, limit
	if !t.ReadOnly && u.KernelReadOnly {
		s.State = "DEGRADED_RO"
	}
	if u.HasBtrfsDetail {
		s.UnallocatedBytes, s.SlackBytes = &u.UnallocatedBytes, &u.SlackBytes
		if u.SlackBytes > 0 && s.State == "OK" {
			s.State = "RESIZE_SLACK_AVAILABLE"
		}
		if u.UnallocatedShortfall(t.MinUnallocatedPct, t.MinUnallocatedBytesParsed) != "" && s.State != "DEGRADED_RO" {
			s.State = "LOW_UNALLOCATED"
		}
	}
	if !t.ReadOnly && u.UsedPct() > t.HighWatermarkPct && s.State == "OK" {
		s.State = "ABOVE_HIGH_WM"
	}
	if u.DetailTimedOut {
		s.Note = "Btrfs detail took longer than " + DetailTimeout.String() + "; showing statfs figures only"
		if s.State == "OK" {
			s.State = "SLOW"
		}
	}
	return s
}

// What limits Tier.AvailableBytes.
const (
	LimitFree          = "free"
	LimitHighWatermark = "high_watermark"
	LimitMinFree       = "min_free"
	LimitMinFileSize   = "min_file_size" // the smallest file it accepts does not fit
	LimitReadOnly      = "read_only"
)

// available follows the planner's rules for accepting a file, and never exceeds what the file system reports as free.
func available(t config.TierConfig, u btrfs.Usage) (uint64, string) {
	if t.ReadOnly || u.KernelReadOnly {
		return 0, LimitReadOnly
	}
	left := func(limit uint64) uint64 { return limit - min(limit, u.UsedBytes) }
	avail, limit := min(u.FreeBytes, left(u.TotalBytes)), LimitFree
	if n := left(u.TotalBytes - min(u.TotalBytes, t.MinFreeBytesParsed)); n < avail {
		avail, limit = n, LimitMinFree
	}
	if n := left(uint64(float64(u.TotalBytes) * t.HighWatermarkPct / 100)); n < avail {
		avail, limit = n, LimitHighWatermark
	}
	if t.MinFileSizeParsed > 0 && avail < uint64(t.MinFileSizeParsed) {
		// Keep a full tier's own reason, unless no file it accepts could ever fit.
		if avail > 0 || uint64(t.MinFileSizeParsed) > u.TotalBytes {
			limit = LimitMinFileSize
		}
		avail = 0
	}
	return avail, limit
}
