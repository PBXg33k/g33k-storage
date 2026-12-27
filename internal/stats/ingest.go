package stats

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/events"
	"github.com/PBXg33k/g33k-storage/internal/tierstat"
	"golang.org/x/sys/unix"
)

const (
	chunkSize = 1 << 20
	maxLine   = 16 << 20
)

var eventFile = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}\.ndjson$`)

// Scan ingests whatever was appended to the event files since the last call. Each chunk is stored
// together with its position, so nothing is lost or counted twice if the process stops midway.
// Files are read in order; on an error later files wait for the next call.
func (d *DB) Scan(dir string) error {
	ents, err := os.ReadDir(dir) // sorted by name, so by day
	if err != nil {
		return err
	}
	present := map[string]bool{}
	for _, ent := range ents {
		if !eventFile.MatchString(ent.Name()) || !ent.Type().IsRegular() {
			continue
		}
		present[ent.Name()] = true
		if err := d.scanFile(dir, ent.Name()); err != nil {
			return fmt.Errorf("%s: %w", ent.Name(), err)
		}
	}
	return d.forgetFiles(present)
}

func (d *DB) forgetFiles(present map[string]bool) error {
	rows, err := d.w.Query("SELECT name FROM files")
	if err != nil {
		return err
	}
	defer rows.Close()
	var gone []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return err
		}
		if !present[n] {
			gone = append(gone, n)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	_ = rows.Close() // frees the only write connection
	for _, n := range gone {
		if _, err := d.w.Exec("DELETE FROM files WHERE name = ?", n); err != nil {
			return err
		}
	}
	return nil
}

func (d *DB) scanFile(dir, name string) error {
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return errors.New("not a regular file")
	}
	var offset int64
	var inode uint64
	err = d.w.QueryRow("SELECT offset, inode FROM files WHERE name = ?", name).Scan(&offset, &inode)
	if err != nil && err != sql.ErrNoRows {
		return err
	}
	if inode != st.Ino || st.Size < offset {
		offset = 0 // replaced or restored; rows already present are ignored
	}
	if st.Size == offset {
		return nil
	}
	size := chunkSize
	for {
		buf := make([]byte, size)
		n, err := f.ReadAt(buf, offset)
		if err != nil && err != io.EOF {
			return err
		}
		eof := err == io.EOF
		end := bytes.LastIndexByte(buf[:n], '\n') + 1
		if end == 0 {
			if eof || n == 0 {
				return nil // the last line is not complete yet
			}
			if size < maxLine {
				size *= 2
				continue
			}
			// A line no event can have: skip this part. The rest is then malformed too.
			end = n
		}
		if err := d.tx(func(tx *sql.Tx) error {
			bad := 0
			for line := range bytes.SplitSeq(buf[:end], []byte{'\n'}) {
				if len(bytes.TrimSpace(line)) == 0 {
					continue
				}
				err := d.ingestLine(tx, line)
				if errors.Is(err, errBadLine) {
					bad++
				} else if err != nil {
					return err
				}
			}
			if bad > 0 {
				if _, err := tx.Exec(`INSERT INTO meta VALUES ('bad_lines', ?) ON CONFLICT (key) DO UPDATE
					SET value = CAST(value AS INTEGER) + excluded.value`, bad); err != nil {
					return err
				}
			}
			_, err := tx.Exec(`INSERT INTO files VALUES (?, ?, ?) ON CONFLICT (name) DO UPDATE
				SET inode = excluded.inode, offset = excluded.offset`, name, st.Ino, offset+int64(end))
			return err
		}); err != nil {
			return err
		}
		offset += int64(end)
		size = chunkSize
		if eof {
			return nil
		}
	}
}

// errBadLine marks a line that can never be ingested: torn, malformed, or of an unknown kind.
var errBadLine = errors.New("bad line")

func decode[T any](line []byte) (T, error) {
	var ev T
	if err := json.Unmarshal(line, &ev); err != nil {
		return ev, errBadLine
	}
	return ev, nil
}

func (d *DB) ingestLine(tx *sql.Tx, line []byte) error {
	h, err := decode[events.Header](line)
	if err != nil {
		return err
	}
	if h.V != events.Version || h.RunID == "" || h.Seq < 1 || h.TS.IsZero() {
		return errBadLine
	}
	ts := h.TS.UnixMilli()
	var horizon int64
	if err := tx.QueryRow("SELECT CAST(value AS INTEGER) FROM meta WHERE key = 'horizon'").Scan(&horizon); err != nil && err != sql.ErrNoRows {
		return err
	}
	if ts < horizon {
		return nil
	}
	switch h.Type {
	case "run_start":
		ev, err := decode[events.RunStart](line)
		if err != nil {
			return err
		}
		return d.ingestRunStart(tx, ev, ts)
	case "run_planned":
		ev, err := decode[events.RunPlanned](line)
		if err != nil {
			return err
		}
		if ev.DegradedTiers == nil {
			ev.DegradedTiers = []string{}
		}
		degraded, err := json.Marshal(ev.DegradedTiers)
		if err != nil {
			return err
		}
		if err := ensureRun(tx, h.RunID, ts); err != nil {
			return err
		}
		if ev.Scan == nil {
			ev.Scan = []events.TierScan{}
		}
		scanTimes, err := json.Marshal(ev.Scan)
		if err != nil {
			return err
		}
		var passes *int64
		if ev.PassesMS > 0 {
			passes = &ev.PassesMS
		}
		if _, err := tx.Exec("UPDATE runs SET planned_moves = ?, planned_bytes = ?, plan_ms = ?, degraded = ?, progress = NULL, scan = ?, passes_ms = ? WHERE run_id = ?",
			ev.PlannedMoves, int64(ev.PlannedBytes), ev.PlanMS, string(degraded), string(scanTimes), passes, h.RunID); err != nil {
			return err
		}
		return nil
	case "plan_progress":
		if _, err := decode[events.PlanProgress](line); err != nil {
			return err
		}
		if err := ensureRun(tx, h.RunID, ts); err != nil {
			return err
		}
		// Only the latest is kept, and only until the plan is done: the line is shown as is.
		_, err := tx.Exec(`UPDATE runs SET progress = ? WHERE run_id = ? AND ended IS NULL AND planned_moves IS NULL
			AND COALESCE(json_extract(progress, '$.seq'), 0) < ?`, string(line), h.RunID, h.Seq)
		return err
	case "move_start":
		ev, err := decode[events.MoveStart](line)
		if err != nil {
			return err
		}
		return d.ingestMoveStart(tx, h, ev.MoveInfo, ts)
	case "move":
		ev, err := decode[events.Move](line)
		if err != nil {
			return err
		}
		return d.ingestMove(tx, moveRow{Header: h, MoveInfo: ev.MoveInfo, outcome: outcomeMoved, duration: &ev.DurationMS})
	case "move_failed":
		ev, err := decode[events.MoveFailed](line)
		if err != nil {
			return err
		}
		return d.ingestMove(tx, moveRow{Header: h, MoveInfo: ev.MoveInfo, outcome: outcomeFailed, duration: &ev.DurationMS, error: ev.Error})
	case "move_skipped":
		ev, err := decode[events.MoveSkipped](line)
		if err != nil {
			return err
		}
		return d.ingestMove(tx, moveRow{Header: h, MoveInfo: ev.MoveInfo, outcome: outcomeSkipped, skip: ev.Skip})
	case "run_end":
		ev, err := decode[events.RunEnd](line)
		if err != nil {
			return err
		}
		if err := ensureRun(tx, h.RunID, ts); err != nil {
			return err
		}
		if _, err := tx.Exec("DELETE FROM active_moves WHERE run_id = ?", h.RunID); err != nil {
			return err
		}
		_, err = tx.Exec(`UPDATE runs SET progress = NULL, ended = ?, status = ?, stage = ?, error = ?, exit_code = ?, attempted = ?, succeeded = ?,
			skipped_open = ?, skipped_other = ?, failed = ?, bytes_moved = ?, peak_concurrency = MAX(peak_concurrency, ?), duration_ms = ? WHERE run_id = ?`,
			ts, ev.Status, ev.Stage, ev.Error, ev.ExitCode, ev.Attempted, ev.Succeeded,
			ev.SkippedOpen, ev.SkippedOther, ev.Failed, int64(ev.BytesMoved), ev.PeakConcurrency, ev.DurationMS, h.RunID)
		return err
	case "unit_result":
		ev, err := decode[events.UnitResult](line)
		if err != nil {
			return err
		}
		if _, err := tx.Exec("INSERT OR IGNORE INTO unit_results VALUES (?, ?, ?, ?, ?, ?, ?)",
			h.RunID, h.Seq, ts, ev.InvocationID, ev.ServiceResult, ev.ExitCode, ev.ExitStatus); err != nil {
			return err
		}
		if ev.InvocationID == "" {
			return nil
		}
		// The service has stopped, so a run of it without an end was killed.
		if _, err = tx.Exec("UPDATE runs SET status = 'interrupted' WHERE invocation_id = ? AND ended IS NULL", ev.InvocationID); err != nil {
			return err
		}
		_, err = tx.Exec("DELETE FROM active_moves WHERE run_id IN (SELECT run_id FROM runs WHERE ended IS NOT NULL OR status <> 'running')")
		return err
	case "tier_usage":
		ev, err := decode[struct{ Tiers []tierstat.Tier }](line)
		if err != nil {
			return err
		}
		return d.ingestUsage(tx, h.TS, ev.Tiers, line)
	case "tier_projection":
		if _, err := decode[events.TierProjection](line); err != nil {
			return err
		}
		return keepLatest(tx, "projection", ts, line)
	}
	return errBadLine
}

// ensureRun covers a run whose first event is missing.
func ensureRun(tx *sql.Tx, runID string, ts int64) error {
	_, err := tx.Exec("INSERT OR IGNORE INTO runs (run_id, started, status) VALUES (?, ?, 'running')", runID, ts)
	return err
}

func (d *DB) ingestRunStart(tx *sql.Tx, ev events.RunStart, ts int64) error {
	if err := ensureRun(tx, ev.RunID, ts); err != nil {
		return err
	}
	if _, err := tx.Exec("UPDATE runs SET started = ?, trigger = ?, invocation_id = ?, filter = ? WHERE run_id = ?",
		ts, ev.Trigger, ev.InvocationID, ev.Filter, ev.RunID); err != nil {
		return err
	}
	if _, err := tx.Exec(`INSERT INTO meta VALUES ('first_run_start', ?) ON CONFLICT (key) DO UPDATE
		SET value = excluded.value WHERE CAST(excluded.value AS INTEGER) < CAST(value AS INTEGER)`, ts); err != nil {
		return err
	}
	if ev.Trigger == "service" {
		// systemd runs the service once at a time. A manual run proves nothing yet: it may fail on the lock.
		if _, err := tx.Exec("UPDATE runs SET status = 'interrupted' WHERE ended IS NULL AND trigger = 'service' AND started < ? AND run_id <> ?", ts, ev.RunID); err != nil {
			return err
		}
		_, err := tx.Exec("DELETE FROM active_moves WHERE run_id IN (SELECT run_id FROM runs WHERE ended IS NOT NULL OR status <> 'running')")
		return err
	}
	return nil
}

func (d *DB) ingestMoveStart(tx *sql.Tx, h events.Header, m events.MoveInfo, ts int64) error {
	op := m.Op
	if op <= 0 {
		op = int(h.Seq)
	}
	if err := ensureRun(tx, h.RunID, ts); err != nil {
		return err
	}
	// Starting a copy needs the mover's lock, so any earlier running run is over.
	if _, err := tx.Exec(`UPDATE runs SET status = 'interrupted' WHERE ended IS NULL AND status = 'running' AND run_id <> ?
		AND started < (SELECT started FROM runs WHERE run_id = ?)`, h.RunID, h.RunID); err != nil {
		return err
	}
	if _, err := tx.Exec("DELETE FROM active_moves WHERE run_id IN (SELECT run_id FROM runs WHERE ended IS NOT NULL OR status <> 'running')"); err != nil {
		return err
	}
	paths, err := json.Marshal(m.Paths)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(`INSERT OR IGNORE INTO active_moves (run_id, op, seq, ts, kind, src, src_rank, dst, dst_rank, direction, size, paths, path_count, rescue)
		SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
		WHERE EXISTS (SELECT 1 FROM runs WHERE run_id = ? AND ended IS NULL AND status = 'running')
		  AND NOT EXISTS (SELECT 1 FROM moves WHERE run_id = ? AND op = ? AND op > 0)`,
		h.RunID, op, h.Seq, ts, m.Kind, m.Src, m.SrcRank, m.Dst, m.DstRank, direction(m.SrcRank, m.DstRank),
		m.Size, string(paths), len(m.Paths), m.Rescue,
		h.RunID, h.RunID, op); err != nil {
		return err
	}
	_, err = tx.Exec(`UPDATE runs SET peak_concurrency = MAX(peak_concurrency, (SELECT COUNT(*) FROM active_moves WHERE run_id = ?)) WHERE run_id = ?`,
		h.RunID, h.RunID)
	return err
}

type moveRow struct {
	events.Header
	events.MoveInfo
	outcome  string
	skip     string
	duration *int64
	error    string
	approx   bool
}

func (d *DB) ingestMove(tx *sql.Tx, m moveRow) error {
	if m.Op > 0 {
		if _, err := tx.Exec("DELETE FROM active_moves WHERE run_id = ? AND op = ?", m.RunID, m.Op); err != nil {
			return err
		}
	}
	added, err := d.insertMove(tx, m, true)
	if err != nil || !added {
		return err
	}
	if err := ensureRun(tx, m.RunID, m.TS.UnixMilli()); err != nil {
		return err
	}
	// Moving needs the mover's lock, so any earlier run is over.
	if _, err = tx.Exec(`UPDATE runs SET status = 'interrupted' WHERE ended IS NULL AND status = 'running' AND run_id <> ?
		AND started < (SELECT started FROM runs WHERE run_id = ?)`, m.RunID, m.RunID); err != nil {
		return err
	}
	_, err = tx.Exec("DELETE FROM active_moves WHERE run_id IN (SELECT run_id FROM runs WHERE ended IS NOT NULL OR status <> 'running')")
	return err
}

// insertMove adds a move and counts it. It returns false if it was already present. With row unset only
// the totals are updated, and the caller must prevent duplicates.
func (d *DB) insertMove(tx *sql.Tx, m moveRow, row bool) (bool, error) {
	day, dir := d.day(m.TS), direction(m.SrcRank, m.DstRank)
	if row {
		paths, err := json.Marshal(m.Paths)
		if err != nil {
			return false, err
		}
		res, err := tx.Exec(`INSERT OR IGNORE INTO moves (run_id, seq, op, ts, day, outcome, skip, kind, reason, rule, src, src_rank,
			dst, dst_rank, direction, size, paths, path_count, duration_ms, error, rescue, approx)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			m.RunID, m.Seq, m.Op, m.TS.UnixMilli(), day, m.outcome, m.skip, m.Kind, m.Reason, m.Rule, m.Src, m.SrcRank,
			m.Dst, m.DstRank, dir, m.Size, string(paths), len(m.Paths), m.duration, m.error, m.Rescue, m.approx)
		if err != nil {
			return false, err
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			return false, err
		}
	}
	_, err := tx.Exec(`INSERT INTO daily VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?) ON CONFLICT DO UPDATE
		SET moves = moves + 1, names = names + excluded.names, bytes = bytes + excluded.bytes`,
		day, m.outcome, m.skip, m.Kind, m.Src, m.Dst, dir, m.approx, len(m.Paths), m.Size)
	return err == nil, err
}

func (d *DB) ingestUsage(tx *sql.Tx, at time.Time, tiers []tierstat.Tier, line []byte) error {
	ts, day := at.UnixMilli(), d.day(at)
	for _, t := range tiers {
		if t.Error != "" {
			continue // no sizes; only the current state is shown
		}
		if _, err := tx.Exec("INSERT OR IGNORE INTO usage VALUES (?, ?, ?, ?, ?)",
			ts, t.ID, int64(t.TotalBytes), int64(t.UsedBytes), t.State); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT INTO usage_daily VALUES (?, ?, ?, ?, ?) ON CONFLICT DO UPDATE
			SET ts = excluded.ts, total = excluded.total, used = excluded.used WHERE excluded.ts > ts`,
			day, t.ID, ts, int64(t.TotalBytes), int64(t.UsedBytes)); err != nil {
			return err
		}
	}
	return keepLatest(tx, "usage", ts, line)
}

// keepLatest stores line in meta under key, unless a newer one is stored already.
func keepLatest(tx *sql.Tx, key string, ts int64, line []byte) error {
	var last int64
	if err := tx.QueryRow("SELECT CAST(value AS INTEGER) FROM meta WHERE key = ?", key+"_ts").Scan(&last); err != nil && err != sql.ErrNoRows {
		return err
	}
	if ts < last {
		return nil
	}
	return setMeta(tx, map[string]string{key + "_ts": strconv.FormatInt(ts, 10), key: string(line)})
}

func setMeta(tx *sql.Tx, kv map[string]string) error {
	for k, v := range kv {
		if _, err := tx.Exec("INSERT INTO meta VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value", k, v); err != nil {
			return err
		}
	}
	return nil
}
