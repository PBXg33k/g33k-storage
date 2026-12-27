// Package stats turns g33k-storage's event files into totals and history, and serves them read-only over HTTP.
package stats

import (
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

const schemaVersion = 3

// Every time column is in Unix milliseconds. Days are calendar days in the configured time zone.
//
// Daily totals are kept forever and cannot be recomputed from moves, which are pruned. They are only
// changed in the transaction that adds a move.
const schema = `
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS files (
	name   TEXT PRIMARY KEY,
	inode  INTEGER NOT NULL,
	offset INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS runs (
	run_id        TEXT PRIMARY KEY,
	started       INTEGER NOT NULL,
	ended         INTEGER,
	trigger       TEXT NOT NULL DEFAULT '',
	invocation_id TEXT NOT NULL DEFAULT '',
	filter        TEXT NOT NULL DEFAULT '',
	planned_moves INTEGER,
	planned_bytes INTEGER,
	plan_ms       INTEGER,
	degraded      TEXT NOT NULL DEFAULT '[]',
	status        TEXT NOT NULL,
	stage         TEXT NOT NULL DEFAULT '',
	error         TEXT NOT NULL DEFAULT '',
	exit_code     INTEGER,
	attempted     INTEGER NOT NULL DEFAULT 0,
	succeeded     INTEGER NOT NULL DEFAULT 0,
	skipped_open  INTEGER NOT NULL DEFAULT 0,
	skipped_other INTEGER NOT NULL DEFAULT 0,
	failed           INTEGER NOT NULL DEFAULT 0,
	bytes_moved      INTEGER NOT NULL DEFAULT 0,
	peak_concurrency INTEGER NOT NULL DEFAULT 0,
	duration_ms      INTEGER,
	progress         TEXT,                       -- the latest plan_progress event while planning
	scan             TEXT NOT NULL DEFAULT '[]', -- run_planned's per-tier scan times
	passes_ms        INTEGER
);
CREATE INDEX IF NOT EXISTS idx_runs_started ON runs (started);
CREATE INDEX IF NOT EXISTS idx_runs_invocation ON runs (invocation_id);

CREATE TABLE IF NOT EXISTS unit_results (
	run_id         TEXT NOT NULL,
	seq            INTEGER NOT NULL,
	ts             INTEGER NOT NULL,
	invocation_id  TEXT NOT NULL,
	service_result TEXT NOT NULL,
	exit_code      TEXT NOT NULL,
	exit_status    TEXT NOT NULL,
	UNIQUE (run_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_unit_results_invocation ON unit_results (invocation_id);

CREATE TABLE IF NOT EXISTS moves (
	id          INTEGER PRIMARY KEY,
	run_id      TEXT NOT NULL,
	seq         INTEGER NOT NULL,
	op          INTEGER NOT NULL DEFAULT 0,
	ts          INTEGER NOT NULL,
	day         TEXT NOT NULL,
	outcome     TEXT NOT NULL,
	skip        TEXT NOT NULL,
	kind        TEXT NOT NULL,
	reason      TEXT NOT NULL,
	rule        TEXT NOT NULL,
	src         TEXT NOT NULL,
	src_rank    INTEGER NOT NULL,
	dst         TEXT NOT NULL,
	dst_rank    INTEGER NOT NULL,
	direction   TEXT NOT NULL,
	size        INTEGER NOT NULL,
	paths       TEXT NOT NULL,
	path_count  INTEGER NOT NULL,
	duration_ms INTEGER,
	error       TEXT NOT NULL,
	rescue      INTEGER NOT NULL,
	approx      INTEGER NOT NULL,
	UNIQUE (run_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_moves_ts ON moves (ts, id);
CREATE INDEX IF NOT EXISTS idx_moves_outcome ON moves (outcome, ts, id);
CREATE INDEX IF NOT EXISTS idx_moves_run_op ON moves (run_id, op) WHERE op > 0;

CREATE TABLE IF NOT EXISTS active_moves (
	run_id     TEXT NOT NULL,
	op         INTEGER NOT NULL,
	seq        INTEGER NOT NULL,
	ts         INTEGER NOT NULL,
	kind       TEXT NOT NULL,
	src        TEXT NOT NULL,
	src_rank   INTEGER NOT NULL,
	dst        TEXT NOT NULL,
	dst_rank   INTEGER NOT NULL,
	direction  TEXT NOT NULL,
	size       INTEGER NOT NULL,
	paths      TEXT NOT NULL,
	path_count INTEGER NOT NULL,
	rescue     INTEGER NOT NULL,
	PRIMARY KEY (run_id, op)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS daily (
	day       TEXT NOT NULL,
	outcome   TEXT NOT NULL,
	skip      TEXT NOT NULL,
	kind      TEXT NOT NULL,
	src       TEXT NOT NULL,
	dst       TEXT NOT NULL,
	direction TEXT NOT NULL,
	approx    INTEGER NOT NULL,
	moves     INTEGER NOT NULL,
	names     INTEGER NOT NULL,
	bytes     INTEGER NOT NULL,
	PRIMARY KEY (day, outcome, skip, kind, src, dst, direction, approx)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS usage (
	ts    INTEGER NOT NULL,
	tier  TEXT NOT NULL,
	total INTEGER NOT NULL,
	used  INTEGER NOT NULL,
	state TEXT NOT NULL,
	PRIMARY KEY (tier, ts)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_usage_ts ON usage (ts);

CREATE TABLE IF NOT EXISTS usage_daily (
	day   TEXT NOT NULL,
	tier  TEXT NOT NULL,
	ts    INTEGER NOT NULL,
	total INTEGER NOT NULL,
	used  INTEGER NOT NULL,
	PRIMARY KEY (day, tier)
) WITHOUT ROWID;
`

// DB is the statistics database.
type DB struct {
	w   *sql.DB // one connection: writes are serialised
	r   *sql.DB // query-only
	loc *time.Location
}

// Open opens or creates the database. Its directory must exist, so an unmounted filesystem cannot
// redirect it elsewhere.
func Open(path string, loc *time.Location) (*DB, error) {
	if loc == time.Local {
		return nil, errors.New("a named time zone is needed") // "Local" can change
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if st, err := os.Stat(filepath.Dir(path)); err != nil {
		return nil, err
	} else if !st.IsDir() {
		return nil, fmt.Errorf("%s is not a directory", filepath.Dir(path))
	}
	// Created here for its mode: it holds file names. SQLite gives its side files the same mode.
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	_ = f.Close()
	d := &DB{loc: loc}
	if d.w, err = openSQL(path, "_txlock=immediate", "_pragma=busy_timeout(10000)", "_pragma=journal_mode(WAL)",
		"_pragma=synchronous(NORMAL)", "_pragma=temp_store(MEMORY)"); err != nil {
		return nil, err
	}
	d.w.SetMaxOpenConns(1)
	if err := d.init(); err != nil {
		d.Close()
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if d.r, err = openSQL(path, "_pragma=busy_timeout(10000)", "_pragma=query_only(1)", "_pragma=temp_store(MEMORY)"); err != nil {
		d.Close()
		return nil, err
	}
	d.r.SetMaxOpenConns(4)
	return d, nil
}

func openSQL(path string, params ...string) (*sql.DB, error) {
	dsn := (&url.URL{Scheme: "file", Path: path}).String()
	for i, p := range params {
		if i == 0 {
			dsn += "?" + p
		} else {
			dsn += "&" + p
		}
	}
	return sql.Open("sqlite", dsn)
}

func (d *DB) init() error {
	var v int
	if err := d.w.QueryRow("PRAGMA user_version").Scan(&v); err != nil {
		return err
	}
	if v > schemaVersion {
		return fmt.Errorf("schema version %d is newer than this program supports (%d)", v, schemaVersion)
	}
	var ddls []string
	if v == 1 {
		ddls = append(ddls,
			"ALTER TABLE runs ADD COLUMN peak_concurrency INTEGER NOT NULL DEFAULT 0",
			"ALTER TABLE moves ADD COLUMN op INTEGER NOT NULL DEFAULT 0")
	}
	if v == 1 || v == 2 {
		ddls = append(ddls,
			"ALTER TABLE runs ADD COLUMN progress TEXT",
			"ALTER TABLE runs ADD COLUMN scan TEXT NOT NULL DEFAULT '[]'",
			"ALTER TABLE runs ADD COLUMN passes_ms INTEGER")
	}
	for _, ddl := range ddls {
		if _, err := d.w.Exec(ddl); err != nil {
			return err
		}
	}
	if _, err := d.w.Exec(schema); err != nil {
		return err
	}
	if _, err := d.w.Exec(fmt.Sprintf("PRAGMA user_version = %d", schemaVersion)); err != nil {
		return err
	}
	// Totals of different days cannot be told apart afterwards, so the zone is fixed once there are any.
	var zone string
	err := d.w.QueryRow("SELECT value FROM meta WHERE key = 'timezone'").Scan(&zone)
	if err == sql.ErrNoRows {
		_, err = d.w.Exec("INSERT INTO meta VALUES ('timezone', ?)", d.loc.String())
		return err
	}
	if err == nil && zone != d.loc.String() {
		err = fmt.Errorf("created with time zone %s, not %s", zone, d.loc)
	}
	return err
}

func (d *DB) Close() error {
	var err error
	for _, db := range []*sql.DB{d.r, d.w} {
		if db != nil {
			if e := db.Close(); e != nil && err == nil {
				err = e
			}
		}
	}
	return err
}

func (d *DB) day(t time.Time) string { return t.In(d.loc).Format(time.DateOnly) }

// tx runs fn in a write transaction.
func (d *DB) tx(fn func(*sql.Tx) error) error {
	tx, err := d.w.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

const (
	outcomeMoved   = "moved"
	outcomeFailed  = "failed"
	outcomeSkipped = "skipped"
)

// direction compares tier ranks. A lower rank is a faster tier; -1 is unknown.
func direction(src, dst int) string {
	switch {
	case src < 0 || dst < 0:
		return "unknown"
	case dst < src:
		return "up"
	case dst > src:
		return "down"
	}
	return "lateral"
}

// Retention sets how long detailed rows are kept. Daily totals are never pruned.
type Retention struct {
	Moves time.Duration // also runs and unit results
	Usage time.Duration
}

// Prune deletes expired rows. Moves older than the recorded horizon are not ingested again, so
// re-reading an event file cannot count them twice.
func (d *DB) Prune(r Retention, now time.Time) error {
	moves, usage := now.Add(-r.Moves).UnixMilli(), now.Add(-r.Usage).UnixMilli()
	return d.tx(func(tx *sql.Tx) error {
		for _, q := range []struct {
			sql string
			arg int64
		}{
			{"DELETE FROM moves WHERE ts < ?", moves},
			{"DELETE FROM active_moves WHERE ts < ?", moves},
			{"DELETE FROM runs WHERE started < ?", moves},
			{"DELETE FROM unit_results WHERE ts < ?", moves},
			{"DELETE FROM usage WHERE ts < ?", usage},
			{`INSERT INTO meta VALUES ('horizon', ?) ON CONFLICT (key) DO UPDATE
				SET value = excluded.value WHERE CAST(excluded.value AS INTEGER) > CAST(value AS INTEGER)`, moves},
		} {
			if _, err := tx.Exec(q.sql, q.arg); err != nil {
				return err
			}
		}
		return nil
	})
}
