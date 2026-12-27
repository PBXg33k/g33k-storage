package store

import (
	"encoding/json"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/events"
)

// PlanScan is what one complete plan's scans took, kept for the progress estimates of later plans.
type PlanScan struct {
	Finished time.Time
	Kind     string // run or projection
	PassesMS int64
	Tiers    []events.TierScan
}

// planScansKept is plenty for the estimate, which only needs the latest scan of each tier.
const planScansKept = 50

// RecordPlanScan adds p and drops the oldest records past planScansKept.
func (s *Store) RecordPlanScan(p PlanScan) error {
	tiers, err := json.Marshal(p.Tiers)
	if err != nil {
		return err
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`INSERT INTO plan_scans (finished_unix, kind, passes_ms, tiers) VALUES (?, ?, ?, ?)`,
		p.Finished.Unix(), p.Kind, p.PassesMS, string(tiers)); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM plan_scans WHERE id <= (SELECT MAX(id) FROM plan_scans) - ?`, planScansKept); err != nil {
		return err
	}
	return tx.Commit()
}

// PlanScans returns the recorded plan scans, newest first.
func (s *Store) PlanScans() ([]PlanScan, error) {
	rows, err := s.db.Query(`SELECT finished_unix, kind, passes_ms, tiers FROM plan_scans ORDER BY id DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PlanScan
	for rows.Next() {
		var p PlanScan
		var fin int64
		var tiers string
		if err := rows.Scan(&fin, &p.Kind, &p.PassesMS, &tiers); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(tiers), &p.Tiers); err != nil {
			continue // written by a newer or broken version: skip it
		}
		p.Finished = time.Unix(fin, 0)
		out = append(out, p)
	}
	return out, rows.Err()
}
