package store

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"
)

// Snapshots let the live DB run on a volatile tmpfs (outside every fanotify-watched tier) while
// verified copies are published on durable storage:
//
//	<dir>/hourly/state-20060102T150405Z.db.gz  (+ .json metadata)
//	<dir>/daily/state-20060102T150405Z.db.gz   (first snapshot of each UTC day)
const (
	snapPrefix  = "state-"
	snapSuffix  = ".db.gz"
	snapTimeFmt = "20060102T150405Z"

	// Staging copies live next to the DB they come from, in directories with these prefixes. Only the
	// snapshot that made one uses it, so with the snapshot lock held any one found is left over from a
	// snapshot or restore that was killed (systemd's stop timeout sends SIGTERM, then SIGKILL).
	snapStagePrefix    = ".snap-"
	restoreStagePrefix = ".restore-"
)

// stageHeadroom is what must stay free on the staging file system once the copy is made, so the live DB
// next to it can still grow: a full tmpfs gives heatd and the mover SQLITE_FULL.
func stageHeadroom(total uint64) uint64 { return max(total/20, 64<<20) }

// statfs reports the space available to an unprivileged writer and the size of the file system at path.
// Tests replace it.
var statfs = func(path string) (avail, total uint64, err error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, 0, err
	}
	return st.Bavail * uint64(st.Bsize), st.Blocks * uint64(st.Bsize), nil
}

// ErrNoSnapshot is returned by Restore when no snapshot passes verification.
var ErrNoSnapshot = errors.New("no valid snapshot found")

type Counts struct {
	FileHeat    int64 `json:"file_heat"`
	DirHeat     int64 `json:"dir_heat"`
	FileHashes  int64 `json:"file_hashes"`
	MoveHistory int64 `json:"move_history"`
}

type SnapshotMeta struct {
	CreatedUnix int64  `json:"created_unix"`
	SHA256      string `json:"sha256"` // of the uncompressed DB
	Size        int64  `json:"size"`
	Counts      Counts `json:"counts"`
}

type SnapshotOptions struct {
	Dir        string
	KeepHourly int
	KeepDaily  int
	Force      bool // bypass the row-count collapse guard
	Now        time.Time
	// Ctx stops a snapshot early (SIGTERM), removing its staging copy. Nil means never.
	Ctx context.Context
}

// IntegrityCheck opens path on its own and runs a full integrity check. It must never be called by
// heatd on a DB located on a watched mount (see heatd.CheckDatabaseNotWatched).
func IntegrityCheck(path string) (Counts, error) {
	return integrityCheck(context.Background(), path)
}

func integrityCheck(ctx context.Context, path string) (Counts, error) {
	var c Counts
	if _, err := os.Stat(path); err != nil {
		return c, err
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return c, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(ctx, "PRAGMA temp_store=MEMORY;"); err != nil {
		return c, err
	}
	if err := checkPragma(ctx, db, "integrity_check(5)"); err != nil {
		return c, err
	}
	for _, q := range []struct {
		table string
		dst   *int64
	}{
		{"file_heat", &c.FileHeat}, {"dir_heat", &c.DirHeat},
		{"file_hashes", &c.FileHashes}, {"move_history", &c.MoveHistory},
	} {
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+q.table).Scan(q.dst); err != nil {
			return c, fmt.Errorf("count %s: %w", q.table, err)
		}
	}
	return c, nil
}

func checkPragma(ctx context.Context, db *sql.DB, pragma string) error {
	rows, err := db.QueryContext(ctx, "PRAGMA "+pragma)
	if err != nil {
		return fmt.Errorf("%s: %w", pragma, err)
	}
	defer rows.Close()
	var bad []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return err
		}
		if s != "ok" {
			bad = append(bad, s)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("%s: %w", pragma, err)
	}
	if len(bad) > 0 {
		return fmt.Errorf("%s failed: %s", pragma, strings.Join(bad, "; "))
	}
	return nil
}

// Snapshot publishes a verified, compressed copy of the DB at src. It returns published=false when
// nothing changed since the newest snapshot. Staging happens next to src (tmpfs): it is fast, adds no
// wear and stays off the fanotify-watched tiers. Callers must serialize snapshots (the snapshot lock):
// staging copies left by killed snapshots are removed first, as is this one when o.Ctx ends.
func Snapshot(src string, o SnapshotOptions) (path string, published bool, err error) {
	if o.Dir == "" {
		return "", false, errors.New("snapshot dir not configured")
	}
	if _, err := os.Stat(src); err != nil {
		return "", false, fmt.Errorf("source DB: %w", err) // never let SQLite create an empty one
	}
	if o.Now.IsZero() {
		o.Now = time.Now()
	}
	ctx := o.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	if err := RemoveStaleStages(filepath.Dir(src), snapStagePrefix); err != nil {
		return "", false, err
	}
	if err := checkStageSpace(src); err != nil {
		return "", false, err
	}
	stageDir, err := os.MkdirTemp(filepath.Dir(src), snapStagePrefix)
	if err != nil {
		return "", false, err
	}
	defer os.RemoveAll(stageDir)
	stage := filepath.Join(stageDir, "state.db")

	// VACUUM INTO runs in one read transaction, so concurrent writers neither restart nor tear it.
	if err := vacuumInto(ctx, src, stage); err != nil {
		return "", false, err
	}
	counts, err := integrityCheck(ctx, stage)
	if err != nil {
		if ctx.Err() != nil {
			return "", false, ctx.Err()
		}
		return "", false, fmt.Errorf("refusing to publish: %w", err)
	}
	sum, size, err := fileSHA256(ctx, stage)
	if err != nil {
		return "", false, err
	}
	meta := SnapshotMeta{CreatedUnix: o.Now.Unix(), SHA256: sum, Size: size, Counts: counts}

	if prev := newestMeta(o.Dir); prev != nil {
		unchanged := prev.SHA256 == sum
		var guard error
		if !unchanged && !o.Force {
			guard = checkCollapse(prev.Counts, counts)
		}
		if unchanged || guard != nil {
			// Only an intact snapshot may suppress publishing. Restore skips damaged ones, so the live
			// DB may legitimately descend from an older snapshot.
			valid, verr := newestValidMeta(ctx, o.Dir)
			if verr != nil {
				return "", false, verr
			}
			if valid != nil {
				if valid.SHA256 == sum {
					return "", false, nil
				}
				if !o.Force {
					if err := checkCollapse(valid.Counts, counts); err != nil {
						return "", false, err
					}
				}
			}
		}
	}

	name := snapPrefix + o.Now.UTC().Format(snapTimeFmt) + snapSuffix
	hourly := filepath.Join(o.Dir, "hourly")
	if err := publish(ctx, stage, hourly, name, meta); err != nil {
		return "", false, err
	}
	daily := filepath.Join(o.Dir, "daily")
	if !hasSnapshotForDay(daily, o.Now) {
		if err := publish(ctx, stage, daily, name, meta); err != nil {
			return "", false, err
		}
	}
	prune(hourly, o.KeepHourly)
	prune(daily, o.KeepDaily)
	return filepath.Join(hourly, name), true, nil
}

// RemoveStaleStages removes the staging directories with prefix in dir. Only call it with the snapshot
// lock held (or before anything else runs, as restore does), so none of them can still be in use.
func RemoveStaleStages(dir, prefix string) error {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range ents {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), prefix) {
			continue
		}
		p := filepath.Join(dir, e.Name())
		n := treeSize(p)
		if err := os.RemoveAll(p); err != nil {
			return fmt.Errorf("remove stale staging copy: %w", err)
		}
		log.Printf("[db] removed stale staging copy %s (%s) left by an interrupted snapshot or restore", p, mib(n))
	}
	return nil
}

// StageSizes returns how many staging directories (of snapshots and restores) dir holds and their size.
func StageSizes(dir string) (n int, size uint64) {
	ents, _ := os.ReadDir(dir)
	for _, e := range ents {
		if e.IsDir() && (strings.HasPrefix(e.Name(), snapStagePrefix) || strings.HasPrefix(e.Name(), restoreStagePrefix)) {
			n++
			size += treeSize(filepath.Join(dir, e.Name()))
		}
	}
	return n, size
}

func treeSize(dir string) uint64 {
	var n uint64
	_ = filepath.WalkDir(dir, func(_ string, d os.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			if fi, err := d.Info(); err == nil {
				n += uint64(fi.Size())
			}
		}
		return nil
	})
	return n
}

func mib(n uint64) string { return fmt.Sprintf("%.1f MiB", float64(n)/(1<<20)) }

// checkStageSpace refuses to stage a copy of src next to it unless the copy fits with headroom to spare:
// running the file system full would fail the live DB's writers, not just this snapshot.
func checkStageSpace(src string) error {
	var need uint64
	for _, p := range []string{src, src + "-wal"} {
		if fi, err := os.Stat(p); err == nil {
			need += uint64(fi.Size())
		}
	}
	dir := filepath.Dir(src)
	avail, total, err := statfs(dir)
	if err != nil {
		return fmt.Errorf("staging space: %w", err)
	}
	if reserve := stageHeadroom(total); avail < need+reserve {
		return fmt.Errorf("not enough space to stage a snapshot in %s: %s free, the copy needs up to %s and %s must stay free for the live DB",
			dir, mib(avail), mib(need), mib(reserve))
	}
	return nil
}

// checkCollapse guards against an accidentally empty or reset live DB replacing good snapshots.
// file_hashes is a cache and may legitimately be reset, so it is not considered.
func checkCollapse(prev, cur Counts) error {
	if cur.MoveHistory < prev.MoveHistory {
		return fmt.Errorf("refusing to publish: move_history shrank %d -> %d (use --force if intended)", prev.MoveHistory, cur.MoveHistory)
	}
	if prev.FileHeat >= 100 && cur.FileHeat < prev.FileHeat/2 {
		return fmt.Errorf("refusing to publish: file_heat collapsed %d -> %d (use --force if intended)", prev.FileHeat, cur.FileHeat)
	}
	return nil
}

// Restore materializes the newest valid snapshot at dst. An existing dst is left untouched.
func Restore(dst, dir string) (from string, err error) {
	if _, err := os.Stat(dst); err == nil {
		return "", nil
	} else if !os.IsNotExist(err) {
		return "", err
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if _, err := os.Stat(dst + suffix); err == nil {
			return "", fmt.Errorf("%s exists without a main DB; refusing to restore next to it", dst+suffix)
		}
	}
	// The DB is missing, so nothing runs that could be using a staging copy next to it.
	for _, prefix := range []string{restoreStagePrefix, snapStagePrefix} {
		if err := RemoveStaleStages(filepath.Dir(dst), prefix); err != nil {
			return "", err
		}
	}
	for _, p := range listSnapshots(dir) {
		if err := restoreOne(p, dst); err != nil {
			log.Printf("[db] snapshot %s rejected: %v", p, err)
			continue
		}
		return p, nil
	}
	return "", fmt.Errorf("%w in %s", ErrNoSnapshot, dir)
}

func restoreOne(snap, dst string) error {
	meta, err := readMeta(snap)
	if err != nil {
		return err
	}
	stageDir, err := os.MkdirTemp(filepath.Dir(dst), restoreStagePrefix)
	if err != nil {
		return err
	}
	defer os.RemoveAll(stageDir)
	stage := filepath.Join(stageDir, "state.db")
	if err := gunzipTo(snap, stage); err != nil {
		return err
	}
	sum, _, err := fileSHA256(context.Background(), stage)
	if err != nil {
		return err
	}
	if sum != meta.SHA256 {
		return fmt.Errorf("sha256 mismatch")
	}
	if _, err := IntegrityCheck(stage); err != nil {
		return err
	}
	// Link fails if dst appeared meanwhile, so a live DB is never replaced.
	return os.Link(stage, dst)
}

func vacuumInto(ctx context.Context, src, dst string) error {
	db, err := sql.Open("sqlite", src)
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, p := range []string{"PRAGMA busy_timeout=30000;", "PRAGMA temp_store=MEMORY;"} {
		if _, err := db.ExecContext(ctx, p); err != nil {
			return err
		}
	}
	if _, err := db.ExecContext(ctx, "VACUUM INTO ?", dst); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("vacuum into: %w", err)
	}
	return nil
}

// publish writes metadata first and the snapshot last, each fsynced and renamed, so a snapshot that
// is visible is always complete.
func publish(ctx context.Context, stage, dir, name string, meta SnapshotMeta) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	final := filepath.Join(dir, name)
	if err := writeAtomic(final+".json", func(w io.Writer) error {
		_, err := w.Write(append(raw, '\n'))
		return err
	}); err != nil {
		return err
	}
	if err := writeAtomic(final, func(w io.Writer) error {
		in, err := os.Open(stage)
		if err != nil {
			return err
		}
		defer in.Close()
		gz, err := gzip.NewWriterLevel(w, gzip.BestSpeed)
		if err != nil {
			return err
		}
		if _, err := io.Copy(gz, ctxReader{ctx, in}); err != nil {
			return err
		}
		return gz.Close()
	}); err != nil {
		_ = os.Remove(final + ".json")
		return err
	}
	return nil
}

func writeAtomic(final string, fill func(io.Writer) error) error {
	dir := filepath.Dir(final)
	tmp, err := os.CreateTemp(dir, ".tmp-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if err := fill(tmp); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), final); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func gunzipTo(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	gz, err := gzip.NewReader(in)
	if err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, gz); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

// ctxReader fails reads once ctx ends, so long copies stop on SIGTERM.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

func fileSHA256(ctx context.Context, path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, ctxReader{ctx, f})
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

func readMeta(snap string) (*SnapshotMeta, error) {
	raw, err := os.ReadFile(snap + ".json")
	if err != nil {
		return nil, err
	}
	var m SnapshotMeta
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

func newestMeta(dir string) *SnapshotMeta {
	for _, p := range listSnapshots(dir) {
		if m, err := readMeta(p); err == nil {
			return m
		}
	}
	return nil
}

// newestValidMeta returns the metadata of the newest snapshot whose contents match its checksum, or nil
// when there is none. Errors that say nothing about the snapshot itself (e.g. EMFILE) are returned, so
// they can never weaken the collapse guard.
func newestValidMeta(ctx context.Context, dir string) (*SnapshotMeta, error) {
	for _, p := range listSnapshots(dir) {
		m, err := readMeta(p)
		if err == nil {
			var sum string
			if sum, err = gunzipSHA256(ctx, p); err == nil && sum == m.SHA256 {
				return m, nil
			}
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var perr *os.PathError
		if errors.As(err, &perr) && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.EIO) {
			return nil, fmt.Errorf("verify snapshot %s: %w", p, err)
		}
		log.Printf("[db] ignoring damaged snapshot %s", p)
	}
	return nil, nil
}

func gunzipSHA256(ctx context.Context, snap string) (string, error) {
	in, err := os.Open(snap)
	if err != nil {
		return "", err
	}
	defer in.Close()
	gz, err := gzip.NewReader(in)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	if _, err := io.Copy(h, ctxReader{ctx, gz}); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func snapshotNames(dir string) []string {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range ents {
		n := e.Name()
		if strings.HasPrefix(n, snapPrefix) && strings.HasSuffix(n, snapSuffix) {
			out = append(out, n)
		}
	}
	sort.Sort(sort.Reverse(sort.StringSlice(out))) // fixed-width UTC timestamps
	return out
}

// listSnapshots returns every snapshot, newest first.
func listSnapshots(dir string) []string {
	var all []string
	for _, sub := range []string{"hourly", "daily"} {
		for _, n := range snapshotNames(filepath.Join(dir, sub)) {
			all = append(all, filepath.Join(dir, sub, n))
		}
	}
	sort.SliceStable(all, func(i, j int) bool { return filepath.Base(all[i]) > filepath.Base(all[j]) })
	return all
}

func hasSnapshotForDay(dir string, now time.Time) bool {
	day := snapPrefix + now.UTC().Format("20060102")
	for _, n := range snapshotNames(dir) {
		if strings.HasPrefix(n, day) {
			return true
		}
	}
	return false
}

func prune(dir string, keep int) {
	if keep < 1 {
		return
	}
	names := snapshotNames(dir)
	for i := keep; i < len(names); i++ {
		p := filepath.Join(dir, names[i])
		if err := os.Remove(p); err != nil {
			log.Printf("[db] prune %s: %v", p, err)
			continue
		}
		_ = os.Remove(p + ".json")
	}
}
