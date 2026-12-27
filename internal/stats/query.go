package stats

import (
	"database/sql"
	"encoding/json"
	"strings"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/events"
	"github.com/PBXg33k/g33k-storage/internal/tierstat"
)

// where builds a condition from the filters that are set.
type where struct {
	conds []string
	args  []any
}

func (w *where) add(cond string, args ...any) {
	w.conds = append(w.conds, cond)
	w.args = append(w.args, args...)
}

func (w *where) eq(col, v string) {
	if v != "" {
		w.add(col+" = ?", v)
	}
}

func (w *where) String() string {
	if len(w.conds) == 0 {
		return ""
	}
	return " WHERE " + strings.Join(w.conds, " AND ")
}

// query collects all rows. The result is never nil, so it encodes as a list.
func query[T any](db *sql.DB, scan func(*sql.Rows) (T, error), q string, args ...any) ([]T, error) {
	rows, err := db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []T{}
	for rows.Next() {
		v, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// TotalsFilter selects daily totals. Days are inclusive; empty fields do not filter.
type TotalsFilter struct {
	From, To, Kind string
}

func (f TotalsFilter) where() *where {
	w := &where{}
	if f.From != "" {
		w.add("day >= ?", f.From)
	}
	if f.To != "" {
		w.add("day <= ?", f.To)
	}
	w.eq("kind", f.Kind)
	return w
}

type Total struct {
	Day       string `json:"day,omitempty"`
	Outcome   string `json:"outcome"`
	Skip      string `json:"skip,omitempty"`
	Kind      string `json:"kind,omitempty"`
	Src       string `json:"src,omitempty"`
	Dst       string `json:"dst,omitempty"`
	Direction string `json:"direction"`
	Moves     int64  `json:"moves"`
	Names     int64  `json:"names"` // hardlinked names move together
	Bytes     int64  `json:"bytes"`
	// ApproxMoves is how many of the moves were backfilled.
	ApproxMoves int64 `json:"approx_moves"`
}

const sums = "SUM(moves), SUM(names), SUM(bytes), SUM(moves * approx)"

// Summary returns totals by outcome, direction and kind.
func (d *DB) Summary(f TotalsFilter) ([]Total, error) {
	w := f.where()
	return query(d.r, func(r *sql.Rows) (t Total, err error) {
		err = r.Scan(&t.Outcome, &t.Skip, &t.Kind, &t.Direction, &t.Moves, &t.Names, &t.Bytes, &t.ApproxMoves)
		return
	}, "SELECT outcome, skip, kind, direction, "+sums+" FROM daily"+w.String()+
		" GROUP BY outcome, skip, kind, direction ORDER BY outcome, direction, kind, skip", w.args...)
}

// Matrix returns the moves that succeeded from each tier to each other tier.
func (d *DB) Matrix(f TotalsFilter) ([]Total, error) {
	w := f.where()
	w.eq("outcome", outcomeMoved)
	return query(d.r, func(r *sql.Rows) (t Total, err error) {
		err = r.Scan(&t.Outcome, &t.Src, &t.Dst, &t.Direction, &t.Moves, &t.Names, &t.Bytes, &t.ApproxMoves)
		return
	}, "SELECT outcome, src, dst, direction, "+sums+" FROM daily"+w.String()+
		" GROUP BY outcome, src, dst, direction ORDER BY src, dst, direction", w.args...)
}

// Daily returns totals by day, outcome and direction.
func (d *DB) Daily(f TotalsFilter) ([]Total, error) {
	w := f.where()
	return query(d.r, func(r *sql.Rows) (t Total, err error) {
		err = r.Scan(&t.Day, &t.Outcome, &t.Direction, &t.Moves, &t.Names, &t.Bytes, &t.ApproxMoves)
		return
	}, "SELECT day, outcome, direction, "+sums+" FROM daily"+w.String()+
		" GROUP BY day, outcome, direction ORDER BY day, outcome, direction", w.args...)
}

// MovesFilter selects moves, newest first. Empty fields do not filter.
type MovesFilter struct {
	Outcome, Kind, Direction, Src, Dst, Tier, RunID string
	From, To                                        string // days, inclusive
	BeforeTS, BeforeID                              int64  // continue after this move
	Limit                                           int
}

type MoveRecord struct {
	ID         int64     `json:"id"`
	RunID      string    `json:"run_id"`
	TS         time.Time `json:"ts"`
	Outcome    string    `json:"outcome"`
	Skip       string    `json:"skip,omitempty"`
	Kind       string    `json:"kind"`
	Reason     string    `json:"reason"`
	Rule       string    `json:"rule"`
	Src        string    `json:"src"`
	SrcRank    int       `json:"src_rank"`
	Dst        string    `json:"dst"`
	DstRank    int       `json:"dst_rank"`
	Direction  string    `json:"direction"`
	Size       int64     `json:"size"`
	Paths      []string  `json:"paths"` // the first few; invalid UTF-8 is replaced
	PathCount  int       `json:"path_count"`
	DurationMS *int64    `json:"duration_ms,omitempty"`
	Error      string    `json:"error,omitempty"`
	Rescue     bool      `json:"rescue,omitempty"`
	Approx     bool      `json:"approx,omitempty"`
}

const maxPaths = 20

func (d *DB) Moves(f MovesFilter) ([]MoveRecord, error) {
	w := &where{}
	w.eq("outcome", f.Outcome)
	w.eq("kind", f.Kind)
	w.eq("direction", f.Direction)
	w.eq("src", f.Src)
	w.eq("dst", f.Dst)
	w.eq("run_id", f.RunID)
	if f.Tier != "" {
		w.add("(src = ? OR dst = ?)", f.Tier, f.Tier)
	}
	if f.From != "" {
		w.add("day >= ?", f.From)
	}
	if f.To != "" {
		w.add("day <= ?", f.To)
	}
	if f.BeforeID > 0 {
		w.add("(ts, id) < (?, ?)", f.BeforeTS, f.BeforeID)
	}
	w.args = append(w.args, f.Limit)
	return query(d.r, func(r *sql.Rows) (m MoveRecord, err error) {
		var ts int64
		var paths string
		if err = r.Scan(&m.ID, &m.RunID, &ts, &m.Outcome, &m.Skip, &m.Kind, &m.Reason, &m.Rule, &m.Src, &m.SrcRank, &m.Dst, &m.DstRank,
			&m.Direction, &m.Size, &paths, &m.PathCount, &m.DurationMS, &m.Error, &m.Rescue, &m.Approx); err != nil {
			return
		}
		m.TS = time.UnixMilli(ts).UTC()
		var ps []events.Path
		if err = json.Unmarshal([]byte(paths), &ps); err != nil {
			return
		}
		m.Paths = []string{}
		for _, p := range ps[:min(len(ps), maxPaths)] {
			m.Paths = append(m.Paths, strings.ToValidUTF8(string(p), "�"))
		}
		return
	}, `SELECT id, run_id, ts, outcome, skip, kind, reason, rule, src, src_rank, dst, dst_rank, direction, size, paths, path_count,
		duration_ms, error, rescue, approx FROM moves`+w.String()+" ORDER BY ts DESC, id DESC LIMIT ?", w.args...)
}

type ActiveMove struct {
	Op        int       `json:"op"`
	Started   time.Time `json:"started"`
	Kind      string    `json:"kind"`
	Src       string    `json:"src"`
	SrcRank   int       `json:"src_rank"`
	Dst       string    `json:"dst"`
	DstRank   int       `json:"dst_rank"`
	Direction string    `json:"direction"`
	Size      int64     `json:"size"`
	Paths     []string  `json:"paths"`
	PathCount int       `json:"path_count"`
	Rescue    bool      `json:"rescue,omitempty"`
}

type RunRecord struct {
	RunID           string       `json:"run_id"`
	Started         time.Time    `json:"started"`
	Ended           *time.Time   `json:"ended,omitempty"`
	Trigger         string       `json:"trigger,omitempty"`
	Filter          string       `json:"filter,omitempty"`
	Status          string       `json:"status"` // also running, interrupted, start_failed
	Stage           string       `json:"stage,omitempty"`
	Error           string       `json:"error,omitempty"`
	ExitCode        *int         `json:"exit_code,omitempty"`
	PlannedMoves    *int64       `json:"planned_moves,omitempty"`
	PlannedBytes    *int64       `json:"planned_bytes,omitempty"`
	PlanMS          *int64       `json:"plan_ms,omitempty"`
	DegradedTiers   []string     `json:"degraded_tiers"`
	Attempted       int64        `json:"attempted"`
	Succeeded       int64        `json:"succeeded"`
	SkippedOpen     int64        `json:"skipped_open"`
	SkippedOther    int64        `json:"skipped_other"`
	Failed          int64        `json:"failed"`
	BytesMoved      int64        `json:"bytes_moved"`
	PeakConcurrency int          `json:"peak_concurrency,omitempty"`
	ActiveMoves     []ActiveMove `json:"active_moves,omitempty"`
	DurationMS      *int64       `json:"duration_ms,omitempty"`
	ServiceResult   string       `json:"service_result,omitempty"` // systemd's, which covers the whole unit
	ServiceExit     string       `json:"service_exit,omitempty"`
}

// Runs returns runs, newest first. A service start that failed before its run began is one too. Counters
// of a run without an end come from its moves.
func (d *DB) Runs(before int64, limit int) ([]RunRecord, error) {
	recs, err := query(d.r, func(r *sql.Rows) (rec RunRecord, err error) {
		var started int64
		var ended sql.NullInt64
		var degraded string
		if err = r.Scan(&rec.RunID, &started, &ended, &rec.Trigger, &rec.Filter, &rec.Status, &rec.Stage, &rec.Error, &rec.ExitCode,
			&rec.PlannedMoves, &rec.PlannedBytes, &rec.PlanMS, &degraded, &rec.Attempted, &rec.Succeeded, &rec.SkippedOpen,
			&rec.SkippedOther, &rec.Failed, &rec.BytesMoved, &rec.PeakConcurrency, &rec.DurationMS, &rec.ServiceResult, &rec.ServiceExit); err != nil {
			return
		}
		rec.Started = time.UnixMilli(started).UTC()
		if ended.Valid {
			t := time.UnixMilli(ended.Int64).UTC()
			rec.Ended = &t
		}
		err = json.Unmarshal([]byte(degraded), &rec.DegradedTiers)
		return
	}, `
WITH r AS (
	SELECT run_id, started, ended, trigger, filter, status, stage, error, exit_code, planned_moves, planned_bytes, plan_ms, degraded,
		attempted, succeeded, skipped_open, skipped_other, failed, bytes_moved, peak_concurrency, duration_ms, invocation_id
	FROM runs
	UNION ALL
	SELECT run_id, ts, ts, 'service', '', 'start_failed', '', '', NULL, NULL, NULL, NULL, '[]', 0, 0, 0, 0, 0, 0, 0, NULL, invocation_id
	FROM unit_results u
	WHERE service_result <> 'success' AND NOT EXISTS (SELECT 1 FROM runs WHERE runs.invocation_id = u.invocation_id AND u.invocation_id <> '')
), p AS (
	SELECT * FROM r WHERE started < ? ORDER BY started DESC, run_id LIMIT ?
), m AS (
	SELECT moves.run_id, COUNT(*) AS attempted, SUM(outcome = 'moved') AS succeeded,
		SUM(outcome = 'skipped' AND skip = 'open') AS skipped_open, SUM(outcome = 'skipped' AND skip <> 'open') AS skipped_other,
		SUM(outcome = 'failed') AS failed, SUM(size * (outcome = 'moved')) AS bytes_moved
	FROM moves WHERE run_id IN (SELECT run_id FROM p WHERE ended IS NULL) GROUP BY moves.run_id
)
SELECT p.run_id, p.started, p.ended, p.trigger, p.filter, p.status, p.stage, p.error, p.exit_code, p.planned_moves, p.planned_bytes,
	p.plan_ms, p.degraded, COALESCE(m.attempted, p.attempted), COALESCE(m.succeeded, p.succeeded),
	COALESCE(m.skipped_open, p.skipped_open), COALESCE(m.skipped_other, p.skipped_other), COALESCE(m.failed, p.failed),
	COALESCE(m.bytes_moved, p.bytes_moved), p.peak_concurrency, p.duration_ms,
	COALESCE(u.service_result, ''), COALESCE(u.exit_code || '/' || u.exit_status, '')
FROM p LEFT JOIN m ON m.run_id = p.run_id
LEFT JOIN unit_results u ON u.rowid = (SELECT MAX(rowid) FROM unit_results WHERE invocation_id = p.invocation_id AND p.invocation_id <> '')
ORDER BY p.started DESC, p.run_id`, before, limit)
	if err != nil {
		return nil, err
	}
	for i := range recs {
		if recs[i].Status == "running" && recs[i].Ended == nil {
			active, err := d.activeMoves(recs[i].RunID)
			if err != nil {
				return nil, err
			}
			recs[i].ActiveMoves = active
		}
	}
	return recs, nil
}

func (d *DB) activeMoves(runID string) ([]ActiveMove, error) {
	return query(d.r, func(r *sql.Rows) (m ActiveMove, err error) {
		var ts int64
		var paths string
		if err = r.Scan(&m.Op, &ts, &m.Kind, &m.Src, &m.SrcRank, &m.Dst, &m.DstRank, &m.Direction, &m.Size, &paths, &m.PathCount, &m.Rescue); err != nil {
			return
		}
		m.Started = time.UnixMilli(ts).UTC()
		var ps []events.Path
		if err = json.Unmarshal([]byte(paths), &ps); err != nil {
			return
		}
		m.Paths = []string{}
		for _, p := range ps[:min(len(ps), maxPaths)] {
			m.Paths = append(m.Paths, strings.ToValidUTF8(string(p), "\ufffd"))
		}
		return
	}, `SELECT op, ts, kind, src, src_rank, dst, dst_rank, direction, size, paths, path_count, rescue
		FROM active_moves WHERE run_id = ? ORDER BY ts ASC, op ASC`, runID)
}

// UsageNow is the latest recorded state of every tier, and the latest projection, if any.
type UsageNow struct {
	TS         *time.Time      `json:"ts"`
	Stale      bool            `json:"stale"`
	Tiers      []tierstat.Tier `json:"tiers"`
	Projection *Projection     `json:"projection"`
	StateDB    *StateDB        `json:"state_db"`
}

// StateDB is how full the file system of the live state DB is. Level is "ok", "warning" from
// stateDBWarnPct and "critical" from stateDBCriticalPct: a full one fails heatd's and the mover's writes.
type StateDB struct {
	events.StateDBUsage
	UsedPct float64 `json:"used_pct"`
	Level   string  `json:"level"`
	WarnPct float64 `json:"warn_pct"`
}

const (
	stateDBWarnPct     = 80
	stateDBCriticalPct = 95
)

func newStateDB(u *events.StateDBUsage) *StateDB {
	if u == nil || u.TotalBytes == 0 {
		return nil
	}
	s := &StateDB{StateDBUsage: *u, UsedPct: float64(u.UsedBytes) / float64(u.TotalBytes) * 100, Level: "ok", WarnPct: stateDBWarnPct}
	switch {
	case s.UsedPct >= stateDBCriticalPct:
		s.Level = "critical"
	case s.UsedPct >= stateDBWarnPct:
		s.Level = "warning"
	}
	return s
}

// Projection is where each tier ends up once every pending move is done.
type Projection struct {
	events.TierProjection
	Stale bool `json:"stale"`
}

const (
	// usageStaleAfter allows a few missed 5-minute ticks. A hung mount keeps the collector from running again.
	usageStaleAfter = 16 * time.Minute
	// projectionStaleAfter allows for an hour between projections, a slow plan, and a skipped one while the mover runs.
	projectionStaleAfter = 4 * time.Hour
)

func (d *DB) Usage(now time.Time) (*UsageNow, error) {
	u, err := d.lastUsage()
	if err != nil {
		return nil, err
	}
	out := &UsageNow{Stale: true, Tiers: []tierstat.Tier{}}
	if u != nil {
		out.TS, out.Stale = &u.TS, now.Sub(u.TS) > usageStaleAfter
		if u.Tiers != nil {
			out.Tiers = u.Tiers
		}
		out.StateDB = newStateDB(u.StateDB)
	}
	var s string
	switch err := d.r.QueryRow("SELECT value FROM meta WHERE key = 'projection'").Scan(&s); err {
	case nil:
		p := &Projection{}
		if err := json.Unmarshal([]byte(s), &p.TierProjection); err != nil {
			return nil, err
		}
		if p.Tiers == nil {
			p.Tiers = []events.ProjectedTier{}
		}
		p.Stale = now.Sub(p.TS) > projectionStaleAfter
		out.Projection = p
	case sql.ErrNoRows:
	default:
		return nil, err
	}
	return out, nil
}

type UsageDay struct {
	Day   string `json:"day"`
	Tier  string `json:"tier"`
	Total int64  `json:"total_bytes"`
	Used  int64  `json:"used_bytes"`
}

// UsageDaily returns the last usage recorded on each day.
func (d *DB) UsageDaily(from, to string) ([]UsageDay, error) {
	w := TotalsFilter{From: from, To: to}.where()
	return query(d.r, func(r *sql.Rows) (u UsageDay, err error) {
		err = r.Scan(&u.Day, &u.Tier, &u.Total, &u.Used)
		return
	}, "SELECT day, tier, total, used FROM usage_daily"+w.String()+" ORDER BY day, tier", w.args...)
}
