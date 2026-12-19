// Package holds keeps temporary "do not write to this tier" holds in a small JSON file, so every mover
// run (including timer-driven ones) skips those tiers as a move destination until the hold expires or is
// released. A held tier is still scanned and can still be drained as a source.
package holds

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// Hold stops moves into Tier until Until. A zero Until means until released.
type Hold struct {
	Tier   string    `json:"tier"`
	Until  time.Time `json:"until,omitzero"`
	Reason string    `json:"reason,omitempty"`
	Since  time.Time `json:"since"`
}

func (h Hold) Active(now time.Time) bool {
	return h.Until.IsZero() || now.Before(h.Until)
}

type file struct {
	Holds []Hold `json:"holds"`
}

// Load returns the holds still active at now, sorted by tier. A missing file means no holds.
func Load(path string, now time.Time) ([]Hold, error) {
	all, err := read(path)
	if err != nil {
		return nil, err
	}
	var out []Hold
	for _, h := range all {
		if h.Active(now) {
			out = append(out, h)
		}
	}
	return out, nil
}

// Set adds or replaces the hold on each tier, and drops expired holds from the file.
func Set(path string, now time.Time, add []Hold) error {
	cur, err := Load(path, now)
	if err != nil {
		return err
	}
	byTier := make(map[string]Hold, len(cur)+len(add))
	for _, h := range cur {
		byTier[h.Tier] = h
	}
	for _, h := range add {
		byTier[h.Tier] = h
	}
	return write(path, byTier)
}

// Release removes the holds on the given tiers (all holds when tiers is empty) and returns the tiers released.
func Release(path string, now time.Time, tiers []string) ([]string, error) {
	cur, err := Load(path, now)
	if err != nil {
		return nil, err
	}
	drop := make(map[string]bool, len(tiers))
	for _, t := range tiers {
		drop[t] = true
	}
	keep := make(map[string]Hold, len(cur))
	var released []string
	for _, h := range cur {
		if len(tiers) == 0 || drop[h.Tier] {
			released = append(released, h.Tier)
			continue
		}
		keep[h.Tier] = h
	}
	return released, write(path, keep)
}

func read(path string) ([]Hold, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var f file
	if err := json.Unmarshal(b, &f); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	return f.Holds, nil
}

func write(path string, byTier map[string]Hold) error {
	f := file{Holds: make([]Hold, 0, len(byTier))}
	for _, h := range byTier {
		f.Holds = append(f.Holds, h)
	}
	sort.Slice(f.Holds, func(i, j int) bool { return f.Holds[i].Tier < f.Holds[j].Tier })
	b, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".holds-*.json")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(append(b, '\n')); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o644); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
