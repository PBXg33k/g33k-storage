package store

import (
	"database/sql"
	"fmt"
	"math"
	"os"
	"path"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

type Store struct {
	db *sql.DB
}

type HeatRecord struct {
	RelPath     string
	Score       float64
	UpdatedUnix int64
	ReadCount   int64
	LastTier    string
}

type HashRecord struct {
	TierID  string
	RelPath string
	Size    int64
	MtimeNs int64
	Blake3  string
}

type ReadEvent struct {
	TierID  string
	RelPath string
	RelDir  string
	Count   int64
}

func Open(dbPath string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		return nil, fmt.Errorf("mkdir db dir: %w", err)
	}
	// IMMEDIATE transactions wait on busy_timeout; deferred read-then-write ones fail with BUSY_SNAPSHOT (517).
	db, err := sql.Open("sqlite", dbPath+"?_txlock=immediate")
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", dbPath, err)
	}
	db.SetMaxOpenConns(1)

	pragmas := []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA synchronous=NORMAL;",
		"PRAGMA busy_timeout=5000;",
		"PRAGMA foreign_keys=ON;",
		"PRAGMA temp_store=MEMORY;", // default is /var/tmp
	}
	for _, p := range pragmas {
		if _, err := db.Exec(p); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("exec %s: %w", p, err)
		}
	}

	schema := `
CREATE TABLE IF NOT EXISTS file_heat (
	rel_path     TEXT PRIMARY KEY,
	score        REAL NOT NULL,
	updated_unix INTEGER NOT NULL,
	read_count   INTEGER NOT NULL,
	last_tier    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dir_heat (
	rel_dir      TEXT PRIMARY KEY,
	score        REAL NOT NULL,
	updated_unix INTEGER NOT NULL,
	read_count   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS file_hashes (
	tier_id      TEXT NOT NULL,
	rel_path     TEXT NOT NULL,
	size         INTEGER NOT NULL,
	mtime_ns     INTEGER NOT NULL,
	blake3       TEXT NOT NULL,
	updated_unix INTEGER NOT NULL,
	PRIMARY KEY (tier_id, rel_path)
);

CREATE INDEX IF NOT EXISTS idx_file_hashes_digest ON file_hashes (size, blake3);

CREATE TABLE IF NOT EXISTS move_history (
	id           INTEGER PRIMARY KEY AUTOINCREMENT,
	ts_unix      INTEGER NOT NULL,
	action       TEXT NOT NULL,
	rel_path     TEXT NOT NULL,
	src_tier     TEXT NOT NULL,
	dst_tier     TEXT NOT NULL,
	size_bytes   INTEGER NOT NULL,
	blake3       TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS plan_scans (
	id            INTEGER PRIMARY KEY AUTOINCREMENT,
	finished_unix INTEGER NOT NULL,
	kind          TEXT NOT NULL,
	passes_ms     INTEGER NOT NULL,
	tiers         TEXT NOT NULL
);
`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init schema: %w", err)
	}
	return &Store{db: db}, nil
}

// QuickCheck reports structural corruption. It is cheap enough to run at daemon/mover startup.
func (s *Store) QuickCheck() error {
	return checkPragma(s.db, "quick_check(3)")
}

func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func DecayedScore(score float64, updatedUnix, nowUnix int64, halfLifeHours float64) float64 {
	if score <= 0 || halfLifeHours <= 0 {
		return 0
	}
	dt := float64(nowUnix - updatedUnix)
	if dt <= 0 {
		return score
	}
	return score * math.Pow(0.5, dt/(halfLifeHours*3600.0))
}

func (s *Store) RecordReadBatch(events []ReadEvent, nowUnix int64, halfLifeHours float64) error {
	if len(events) == 0 {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	selFile, err := tx.Prepare(`SELECT score, updated_unix, read_count FROM file_heat WHERE rel_path = ?`)
	if err != nil {
		return err
	}
	defer selFile.Close()

	upFile, err := tx.Prepare(`
		INSERT INTO file_heat (rel_path, score, updated_unix, read_count, last_tier)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(rel_path) DO UPDATE SET
			score = excluded.score,
			updated_unix = excluded.updated_unix,
			read_count = excluded.read_count,
			last_tier = excluded.last_tier
	`)
	if err != nil {
		return err
	}
	defer upFile.Close()

	selDir, err := tx.Prepare(`SELECT score, updated_unix, read_count FROM dir_heat WHERE rel_dir = ?`)
	if err != nil {
		return err
	}
	defer selDir.Close()

	upDir, err := tx.Prepare(`
		INSERT INTO dir_heat (rel_dir, score, updated_unix, read_count)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(rel_dir) DO UPDATE SET
			score = excluded.score,
			updated_unix = excluded.updated_unix,
			read_count = excluded.read_count
	`)
	if err != nil {
		return err
	}
	defer upDir.Close()

	dirIncrements := make(map[string]int64)
	for _, ev := range events {
		if ev.Count <= 0 {
			ev.Count = 1
		}
		var oldScore float64
		var oldUnix, oldCount int64
		err := selFile.QueryRow(ev.RelPath).Scan(&oldScore, &oldUnix, &oldCount)
		if err != nil && err != sql.ErrNoRows {
			return err
		}
		decayed := DecayedScore(oldScore, oldUnix, nowUnix, halfLifeHours)
		newScore := decayed + float64(ev.Count)
		if _, err := upFile.Exec(ev.RelPath, newScore, nowUnix, oldCount+ev.Count, ev.TierID); err != nil {
			return err
		}
		if ev.RelDir != "" && ev.RelDir != "." {
			dirIncrements[ev.RelDir] += ev.Count
		}
	}

	for relDir, cnt := range dirIncrements {
		var oldScore float64
		var oldUnix, oldCount int64
		err := selDir.QueryRow(relDir).Scan(&oldScore, &oldUnix, &oldCount)
		if err != nil && err != sql.ErrNoRows {
			return err
		}
		decayed := DecayedScore(oldScore, oldUnix, nowUnix, halfLifeHours)
		newScore := decayed + float64(cnt)
		if _, err := upDir.Exec(relDir, newScore, nowUnix, oldCount+cnt); err != nil {
			return err
		}
	}

	return tx.Commit()
}

type HeatSnapshot struct {
	FileHeat map[string]float64
	// FileLastRead is the last recorded read of every tracked file (updated_unix), however far its score has
	// decayed. mover.idle_source: heat counts idle age from it.
	FileLastRead map[string]int64
	DirHeat      map[string]float64
	DirCursors   map[string]string
	DirLatestTs  map[string]int64
}

func (s *Store) LoadHeatSnapshot(nowUnix int64, halfLifeHours float64) (*HeatSnapshot, error) {
	fileMap := make(map[string]float64)
	lastRead := make(map[string]int64)
	dirCursors := make(map[string]string)
	dirLatestTs := make(map[string]int64)

	rows, err := s.db.Query(`SELECT rel_path, score, updated_unix FROM file_heat`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var rel string
		var score float64
		var ts int64
		if err := rows.Scan(&rel, &score, &ts); err != nil {
			return nil, err
		}
		lastRead[rel] = ts
		d := DecayedScore(score, ts, nowUnix, halfLifeHours)
		if d >= 0.05 {
			fileMap[rel] = d
		}
		if d >= 0.25 {
			dir := path.Dir(rel)
			if dir != "." && dir != "" {
				prevTs, exists := dirLatestTs[dir]
				if !exists || ts > prevTs || (ts == prevTs && rel > dirCursors[dir]) {
					dirLatestTs[dir] = ts
					dirCursors[dir] = rel
				}
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	dirMap := make(map[string]float64)
	drows, err := s.db.Query(`SELECT rel_dir, score, updated_unix FROM dir_heat`)
	if err != nil {
		return nil, err
	}
	defer drows.Close()
	for drows.Next() {
		var rel string
		var score float64
		var ts int64
		if err := drows.Scan(&rel, &score, &ts); err != nil {
			return nil, err
		}
		d := DecayedScore(score, ts, nowUnix, halfLifeHours)
		if d >= 0.05 {
			dirMap[rel] = d
		}
	}
	if err := drows.Err(); err != nil {
		return nil, err
	}
	return &HeatSnapshot{
		FileHeat:     fileMap,
		FileLastRead: lastRead,
		DirHeat:      dirMap,
		DirCursors:   dirCursors,
		DirLatestTs:  dirLatestTs,
	}, nil
}

// FileHeat returns one file's decayed heat score and its last recorded read (both 0 when the file was never
// read), as LoadHeatSnapshot would give them, without loading the whole table.
func (s *Store) FileHeat(relPath string, nowUnix int64, halfLifeHours float64) (score float64, lastRead int64, err error) {
	var raw float64
	err = s.db.QueryRow(`SELECT score, updated_unix FROM file_heat WHERE rel_path = ?`, relPath).Scan(&raw, &lastRead)
	if err == sql.ErrNoRows {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	return DecayedScore(raw, lastRead, nowUnix, halfLifeHours), lastRead, nil
}

func (s *Store) UpsertHash(rec HashRecord) error {
	_, err := s.db.Exec(`
		INSERT INTO file_hashes (tier_id, rel_path, size, mtime_ns, blake3, updated_unix)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(tier_id, rel_path) DO UPDATE SET
			size = excluded.size,
			mtime_ns = excluded.mtime_ns,
			blake3 = excluded.blake3,
			updated_unix = excluded.updated_unix
	`, rec.TierID, rec.RelPath, rec.Size, rec.MtimeNs, rec.Blake3, time.Now().Unix())
	return err
}

func (s *Store) DeleteHash(tierID, relPath string) error {
	_, err := s.db.Exec(`DELETE FROM file_hashes WHERE tier_id = ? AND rel_path = ?`, tierID, relPath)
	return err
}

func (s *Store) LookupCachedHash(tierID, relPath string, size, mtimeNs int64) (string, bool, error) {
	var digest string
	err := s.db.QueryRow(`
		SELECT blake3 FROM file_hashes
		WHERE tier_id = ? AND rel_path = ? AND size = ? AND mtime_ns = ?
	`, tierID, relPath, size, mtimeNs).Scan(&digest)
	if err == sql.ErrNoRows {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return digest, true, nil
}

func (s *Store) FindMatchingHashes(size int64, blake3Hex string) ([]HashRecord, error) {
	rows, err := s.db.Query(`
		SELECT tier_id, rel_path, size, mtime_ns, blake3
		FROM file_hashes WHERE size = ? AND blake3 = ?
	`, size, blake3Hex)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []HashRecord
	for rows.Next() {
		var r HashRecord
		if err := rows.Scan(&r.TierID, &r.RelPath, &r.Size, &r.MtimeNs, &r.Blake3); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) RecordMove(action, relPath, srcTier, dstTier string, sizeBytes int64, blake3Hex string) error {
	_, err := s.db.Exec(`
		INSERT INTO move_history (ts_unix, action, rel_path, src_tier, dst_tier, size_bytes, blake3)
		VALUES (?, ?, ?, ?, ?, ?, ?)
	`, time.Now().Unix(), action, relPath, srcTier, dstTier, sizeBytes, blake3Hex)
	return err
}

func (s *Store) Stats() (trackedHeatFiles int64, trackedHashes int64, totalMoves int64, err error) {
	if err = s.db.QueryRow(`SELECT COUNT(*) FROM file_heat`).Scan(&trackedHeatFiles); err != nil {
		return
	}
	if err = s.db.QueryRow(`SELECT COUNT(*) FROM file_hashes`).Scan(&trackedHashes); err != nil {
		return
	}
	err = s.db.QueryRow(`SELECT COUNT(*) FROM move_history`).Scan(&totalMoves)
	return
}
