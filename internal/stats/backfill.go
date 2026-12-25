package stats

import (
	"compress/gzip"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/events"
	"github.com/PBXg33k/g33k-storage/internal/tierstat"
)

// backfillRun is the run ID of moves taken from a state DB, whose sequence is the move_history ID.
const backfillRun = "backfill"

type BackfillOptions struct {
	Snapshot string         // state DB snapshot, .db or .db.gz; never the live DB
	Ranks    map[string]int // ranks of tiers that no event mentions; overrides those that do
	Replace  bool           // replace an earlier backfill
	DryRun   bool
	Keep     time.Duration // older moves only count towards the totals
	Now      time.Time
}

type BackfillResult struct {
	Rows, Moves  int64 // rows read, and moves after joining hardlinked names
	Bytes        int64
	From, Before time.Time
	UnknownTiers map[string]int64 // moves with a tier of unknown rank
}

// historyGap is how far apart the rows of one hardlink group can be.
const historyGap = 2

// Backfill adds the moves made before events were recorded. They are approximate: hardlinked names were
// recorded separately, failures and skips not at all, and ranks are today's.
func (d *DB) Backfill(o BackfillOptions) (*BackfillResult, error) {
	src, cleanup, err := openSnapshot(o.Snapshot, d)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	ranks, err := d.currentRanks()
	if err != nil {
		return nil, err
	}
	maps.Copy(ranks, o.Ranks)
	before, err := d.metaInt("first_run_start")
	if err != nil {
		return nil, err
	}
	if before == 0 {
		return nil, errors.New("no recorded run yet: ingest events first, so that no move is counted twice")
	}
	horizon := o.Now.Add(-o.Keep).UnixMilli()
	if h, err := d.metaInt("horizon"); err != nil {
		return nil, err
	} else if h > horizon {
		horizon = h
	}
	res := &BackfillResult{Before: time.UnixMilli(before), UnknownTiers: map[string]int64{}}

	// Seconds in move_history are rounded down, so a move in the second of the first run is ambiguous
	// and left out.
	rows, err := src.Query(`SELECT id, ts_unix, action, CAST(rel_path AS BLOB), src_tier, dst_tier, size_bytes, blake3
		FROM move_history WHERE ts_unix < ? ORDER BY id`, before/1000)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	errDryRun := errors.New("dry run")
	err = d.tx(func(tx *sql.Tx) error {
		var old int64
		if err := tx.QueryRow("SELECT COALESCE(SUM(moves), 0) FROM daily WHERE approx = 1").Scan(&old); err != nil {
			return err
		}
		if old > 0 {
			if !o.Replace {
				return fmt.Errorf("%d moves were backfilled before", old)
			}
			for _, q := range []string{"DELETE FROM moves WHERE approx = 1", "DELETE FROM daily WHERE approx = 1"} {
				if _, err := tx.Exec(q); err != nil {
					return err
				}
			}
		}
		var cur *moveRow
		var curDigest string
		var curTS int64 // of the group's last row
		flush := func() error {
			if cur == nil {
				return nil
			}
			res.Moves++
			res.Bytes += cur.Size
			for id, rank := range map[string]int{cur.Src: cur.SrcRank, cur.Dst: cur.DstRank} {
				if rank < 0 {
					res.UnknownTiers[id]++
				}
			}
			added, err := d.insertMove(tx, *cur, cur.TS.UnixMilli() >= horizon)
			if err == nil && !added {
				err = fmt.Errorf("move %d is already present", cur.Seq)
			}
			return err
		}
		for rows.Next() {
			var id, ts, size int64
			var action, srcTier, dstTier, digest string
			var path []byte
			if err := rows.Scan(&id, &ts, &action, &path, &srcTier, &dstTier, &size, &digest); err != nil {
				return err
			}
			if res.Rows == 0 {
				res.From = time.Unix(ts, 0)
			}
			res.Rows++
			// Empty files all have the same digest, so they are not joined.
			if cur != nil && size > 0 && digest != "" && digest == curDigest && size == cur.Size && action == cur.Kind &&
				srcTier == cur.Src && dstTier == cur.Dst && ts >= curTS && ts-curTS <= historyGap {
				cur.Paths = append(cur.Paths, events.Path(path))
				curTS = ts
				continue
			}
			if err := flush(); err != nil {
				return err
			}
			curDigest, curTS = digest, ts
			cur = &moveRow{
				Header: events.Header{TS: time.Unix(ts, 0), RunID: backfillRun, Seq: id},
				MoveInfo: events.MoveInfo{
					Kind: action, Src: srcTier, SrcRank: rankOf(ranks, srcTier), Dst: dstTier, DstRank: rankOf(ranks, dstTier),
					Size: size, Paths: []events.Path{events.Path(path)},
				},
				outcome: outcomeMoved, approx: true,
			}
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if err := flush(); err != nil {
			return err
		}
		// Totals cannot be restored once lost, so never replace them with fewer.
		if res.Moves < old {
			return fmt.Errorf("snapshot has %d moves, fewer than the %d backfilled before", res.Moves, old)
		}
		if o.DryRun {
			return errDryRun
		}
		return nil
	})
	if err != nil && err != errDryRun {
		return nil, err
	}
	return res, nil
}

func rankOf(ranks map[string]int, id string) int {
	if r, ok := ranks[id]; ok {
		return r
	}
	return -1
}

// currentRanks returns the ranks of the latest usage event.
func (d *DB) currentRanks() (map[string]int, error) {
	ranks := map[string]int{}
	u, err := d.lastUsage()
	if err != nil || u == nil {
		return ranks, err
	}
	for _, t := range u.Tiers {
		ranks[t.ID] = t.Rank
	}
	return ranks, nil
}

type usageEvent struct {
	TS      time.Time            `json:"ts"`
	Tiers   []tierstat.Tier      `json:"tiers"`
	StateDB *events.StateDBUsage `json:"state_db"`
}

// lastUsage returns nil if no usage was recorded.
func (d *DB) lastUsage() (*usageEvent, error) {
	var s string
	err := d.r.QueryRow("SELECT value FROM meta WHERE key = 'usage'").Scan(&s)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	u := &usageEvent{}
	return u, json.Unmarshal([]byte(s), u)
}

func (d *DB) metaInt(key string) (int64, error) {
	var s string
	err := d.r.QueryRow("SELECT value FROM meta WHERE key = ?", key).Scan(&s)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(s, 10, 64)
}

// openSnapshot opens a snapshot without changing it. A compressed one is unpacked next to the statistics
// database first.
func openSnapshot(path string, d *DB) (*sql.DB, func(), error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, nil, err
	}
	// A DB in use can have newer data in its WAL, and immutable ignores it.
	if _, err := os.Stat(path + "-wal"); err == nil {
		return nil, nil, fmt.Errorf("%s is in use; use a snapshot", path)
	}
	cleanup := func() {}
	if strings.HasSuffix(path, ".gz") {
		var dbPath string
		if err := d.w.QueryRow("SELECT file FROM pragma_database_list WHERE name = 'main'").Scan(&dbPath); err != nil {
			return nil, nil, err
		}
		tmp, err := os.CreateTemp(filepath.Dir(dbPath), ".backfill-*.db")
		if err != nil {
			return nil, nil, err
		}
		cleanup = func() { _ = os.Remove(tmp.Name()) }
		err = gunzip(path, tmp)
		if cerr := tmp.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		path = tmp.Name()
	}
	db, err := sql.Open("sqlite", (&url.URL{Scheme: "file", Path: path}).String()+"?mode=ro&immutable=1&_pragma=temp_store(MEMORY)")
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	var check string
	if err = db.QueryRow("PRAGMA quick_check(1)").Scan(&check); err == nil && check != "ok" {
		err = fmt.Errorf("%s is damaged: %s", path, check)
	}
	if err != nil {
		_ = db.Close()
		cleanup()
		return nil, nil, err
	}
	return db, func() { _ = db.Close(); cleanup() }, nil
}

func gunzip(src string, dst io.Writer) error {
	f, err := os.Open(src)
	if err != nil {
		return err
	}
	defer f.Close()
	z, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	if _, err := io.Copy(dst, z); err != nil {
		return err
	}
	return z.Close()
}
