package stats

import (
	"compress/gzip"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/events"
	"github.com/PBXg33k/g33k-storage/internal/store"
	"github.com/PBXg33k/g33k-storage/internal/tierstat"
)

func open(t *testing.T, path string) *DB {
	t.Helper()
	loc, err := time.LoadLocation("Europe/Amsterdam")
	if err != nil {
		t.Fatal(err)
	}
	d, err := Open(path, loc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

func newDB(t *testing.T) *DB { return open(t, filepath.Join(t.TempDir(), "stats.db")) }

var base = time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)

type feed struct {
	t   *testing.T
	dir string
	seq map[string]int64
}

func newFeed(t *testing.T) *feed { return &feed{t, t.TempDir(), map[string]int64{}} }

// add writes an event of a run, at a number of minutes after base.
func (f *feed) add(run, typ string, minute int, ev any) {
	f.t.Helper()
	f.seq[run]++
	b, err := json.Marshal(ev)
	if err != nil {
		f.t.Fatal(err)
	}
	m := map[string]any{}
	if err := json.Unmarshal(b, &m); err != nil {
		f.t.Fatal(err)
	}
	ts := base.Add(time.Duration(minute) * time.Minute)
	m["v"], m["ts"], m["type"], m["run_id"], m["seq"] = 1, ts, typ, run, f.seq[run]
	b, _ = json.Marshal(m)
	f.raw(ts.Format(time.DateOnly)+".ndjson", string(b)+"\n")
}

func (f *feed) raw(name, s string) {
	f.t.Helper()
	fh, err := os.OpenFile(filepath.Join(f.dir, name), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o640)
	if err != nil {
		f.t.Fatal(err)
	}
	defer fh.Close()
	if _, err := fh.WriteString(s); err != nil {
		f.t.Fatal(err)
	}
}

func move(src, dst int, size int64, paths ...events.Path) events.Move {
	return events.Move{MoveInfo: events.MoveInfo{
		Kind: "demote", Src: fmt.Sprintf("t%d", src), SrcRank: src, Dst: fmt.Sprintf("t%d", dst), DstRank: dst, Size: size, Paths: paths,
	}, DurationMS: 5}
}

func scan(t *testing.T, d *DB, f *feed) {
	t.Helper()
	if err := d.Scan(f.dir); err != nil {
		t.Fatal(err)
	}
}

func totals(t *testing.T, d *DB) map[string]string {
	t.Helper()
	ts, err := d.Summary(TotalsFilter{})
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, s := range ts {
		out[s.Outcome+s.Skip+" "+s.Direction] = fmt.Sprintf("%d/%d/%d", s.Moves, s.Names, s.Bytes)
	}
	return out
}

func statuses(t *testing.T, d *DB) map[string]string {
	t.Helper()
	rs, err := d.Runs(1<<62, 100)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, r := range rs {
		out[r.RunID] = r.Status
	}
	return out
}

func TestIngestCountsOnce(t *testing.T) {
	d, f := newDB(t), newFeed(t)
	f.add("A", "run_start", 0, events.RunStart{Trigger: "service", InvocationID: "i1"})
	f.add("A", "run_planned", 1, events.RunPlanned{PlannedMoves: 5, PlannedBytes: 900})
	f.add("A", "move", 2, move(0, 1, 100, "a", "b"))
	f.add("A", "move", 3, move(2, 1, 10, "c"))
	f.add("A", "move", 3, move(1, 1, 1, "c2"))
	f.add("A", "move_failed", 4, events.MoveFailed{MoveInfo: move(0, 1, 7, "d").MoveInfo, Error: "boom"})
	f.add("A", "move_skipped", 4, events.MoveSkipped{MoveInfo: move(0, 1, 8, "e").MoveInfo, Skip: events.SkipOpen})
	want := map[string]string{"moved down": "1/2/100", "moved up": "1/1/10", "moved lateral": "1/1/1", "failed down": "1/1/7", "skippedopen down": "1/1/8"}
	check := func() {
		t.Helper()
		if got := totals(t, d); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatal(got)
		}
	}
	scan(t, d, f)
	check()
	scan(t, d, f)
	check()
	// Replaced by a copy: read again from the start.
	p := filepath.Join(f.dir, "2026-11-30.ndjson")
	b, _ := os.ReadFile(p)
	_ = os.WriteFile(p+".new", b, 0o640)
	_ = os.Rename(p+".new", p)
	scan(t, d, f)
	check()
	// Deleted and restored.
	_ = os.Remove(p)
	scan(t, d, f)
	_ = os.WriteFile(p, b, 0o640)
	scan(t, d, f)
	check()

	rs, _ := d.Runs(1<<62, 10)
	if r := rs[0]; r.Status != "running" || *r.PlannedMoves != 5 || r.Attempted != 5 || r.Succeeded != 3 || r.Failed != 1 || r.SkippedOpen != 1 || r.BytesMoved != 111 {
		t.Fatalf("%+v", r)
	}
	f.add("A", "run_end", 5, events.RunEnd{Status: "partial", Attempted: 5, Succeeded: 3, Failed: 1, SkippedOpen: 1, BytesMoved: 111, ExitCode: 1})
	f.add("U", "unit_result", 6, events.UnitResult{InvocationID: "i1", ServiceResult: "timeout", ExitCode: "exited", ExitStatus: "0"})
	scan(t, d, f)
	rs, _ = d.Runs(1<<62, 10)
	if len(rs) != 1 || rs[0].Status != "partial" || rs[0].Ended == nil || rs[0].ServiceResult != "timeout" || rs[0].ServiceExit != "exited/0" {
		t.Fatalf("%+v", rs)
	}
}

func TestIngestIncompleteAndBadLines(t *testing.T) {
	d, f := newDB(t), newFeed(t)
	name := "2026-11-30.ndjson"
	f.add("A", "move", 0, move(0, 1, 1, "a"))
	f.raw(name, "not json\n\n"+`{"v":2,"ts":"2026-11-30T10:00:00Z","type":"move","run_id":"X","seq":1}`+"\n"+
		`{"v":1,"ts":"2026-11-30T10:00:00Z","type":"new_type","run_id":"X","seq":2}`+"\n")
	half := `{"v":1,"ts":"2026-11-30T10:00:00Z","type":"move","run_id":"X","seq":3,"kind":"demote","src":"a",`
	f.raw(name, half)
	scan(t, d, f)
	if got := totals(t, d)["moved down"]; got != "1/1/1" {
		t.Fatal(got)
	}
	f.raw(name, `"src_rank":0,"dst":"b","dst_rank":1,"size":5,"paths":["p"]}`+"\n")
	scan(t, d, f)
	if got := totals(t, d)["moved down"]; got != "2/2/6" {
		t.Fatal(got)
	}
	if n, _ := d.metaInt("bad_lines"); n != 3 {
		t.Fatal(n)
	}
	// Other files are never read.
	f.raw("notes.txt", "x\n")
	_ = os.Symlink("/etc/passwd", filepath.Join(f.dir, "2026-12-01.ndjson"))
	scan(t, d, f)
	if n, _ := d.metaInt("bad_lines"); n != 3 {
		t.Fatal(n)
	}
}

func TestIngestLongLines(t *testing.T) {
	d, f := newDB(t), newFeed(t)
	var paths []events.Path
	for i := range 40000 {
		paths = append(paths, events.Path(fmt.Sprintf("%0100d", i)))
	}
	f.add("A", "move", 0, move(0, 1, 1, "a"))
	f.add("A", "move", 0, move(0, 1, 1, paths...)) // 4 MB
	f.raw("2026-11-30.ndjson", strings.Repeat("x", maxLine+5)+"\n")
	f.add("A", "move", 0, move(0, 1, 1, "b"))
	scan(t, d, f)
	if got := totals(t, d)["moved down"]; got != "3/40002/3" {
		t.Fatal(got)
	}
	ms, err := d.Moves(MovesFilter{Limit: 10})
	if err != nil || len(ms) != 3 || len(ms[1].Paths) != maxPaths || ms[1].PathCount != 40000 {
		t.Fatal(err, len(ms))
	}
}

func TestMissingEventsDir(t *testing.T) {
	if err := newDB(t).Scan(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("want error")
	}
}

func TestRunStatuses(t *testing.T) {
	start := func(trigger, inv string) events.RunStart {
		return events.RunStart{Trigger: trigger, InvocationID: inv}
	}
	t.Run("power loss", func(t *testing.T) {
		d, f := newDB(t), newFeed(t)
		f.add("A", "run_start", 0, start("service", "i1"))
		f.add("B", "run_start", 1, start("service", "i2"))
		scan(t, d, f)
		if got := statuses(t, d); got["A"] != "interrupted" || got["B"] != "running" {
			t.Fatal(got)
		}
	})
	t.Run("killed", func(t *testing.T) {
		d, f := newDB(t), newFeed(t)
		f.add("A", "run_start", 0, start("service", "i1"))
		f.add("U", "unit_result", 1, events.UnitResult{InvocationID: "i1", ServiceResult: "signal"})
		scan(t, d, f)
		if got := statuses(t, d); len(got) != 1 || got["A"] != "interrupted" {
			t.Fatal(got)
		}
	})
	t.Run("manual run that finds the lock held", func(t *testing.T) {
		d, f := newDB(t), newFeed(t)
		f.add("A", "run_start", 0, start("service", "i1"))
		f.add("M", "run_start", 1, start("manual", ""))
		f.add("M", "run_end", 2, events.RunEnd{Status: "failed", Error: "lock held"})
		f.add("A", "move", 3, move(0, 1, 1, "a"))
		scan(t, d, f)
		if got := statuses(t, d); got["A"] != "running" || got["M"] != "failed" {
			t.Fatal(got)
		}
	})
	t.Run("manual run that moves", func(t *testing.T) {
		d, f := newDB(t), newFeed(t)
		f.add("A", "run_start", 0, start("service", "i1"))
		f.add("M", "run_start", 1, start("manual", ""))
		f.add("M", "move", 2, move(0, 1, 1, "a"))
		scan(t, d, f)
		if got := statuses(t, d); got["A"] != "interrupted" || got["M"] != "running" {
			t.Fatal(got)
		}
	})
	t.Run("failed before the run", func(t *testing.T) {
		d, f := newDB(t), newFeed(t)
		f.add("U", "unit_result", 0, events.UnitResult{InvocationID: "i1", ServiceResult: "exit-code", ExitCode: "exited", ExitStatus: "2"})
		f.add("V", "unit_result", 1, events.UnitResult{InvocationID: "i2", ServiceResult: "success"})
		scan(t, d, f)
		if got := statuses(t, d); len(got) != 1 || got["U"] != "start_failed" {
			t.Fatal(got)
		}
	})
	t.Run("drained", func(t *testing.T) {
		d, f := newDB(t), newFeed(t)
		f.add("A", "run_start", 0, start("service", "i1"))
		f.add("A", "run_end", 1, events.RunEnd{Status: "drained"})
		f.add("U", "unit_result", 2, events.UnitResult{InvocationID: "i1", ServiceResult: "success"})
		scan(t, d, f)
		if got := statuses(t, d); len(got) != 1 || got["A"] != "drained" {
			t.Fatal(got)
		}
	})
}

func TestPruneKeepsTotals(t *testing.T) {
	d, f := newDB(t), newFeed(t)
	f.add("A", "run_start", 0, events.RunStart{})
	f.add("A", "move", 0, move(0, 1, 100, "a"))
	f.add("U", "tier_usage", 0, events.TierUsage{Tiers: []tierstat.Tier{{ID: "t0", TotalBytes: 10, UsedBytes: 5}}})
	scan(t, d, f)
	r := Retention{Moves: 365 * 24 * time.Hour, Usage: 90 * 24 * time.Hour}
	if err := d.Prune(r, base.AddDate(2, 0, 0)); err != nil {
		t.Fatal(err)
	}
	ms, _ := d.Moves(MovesFilter{Limit: 10})
	if len(ms) != 0 || totals(t, d)["moved down"] != "1/1/100" {
		t.Fatal(ms, totals(t, d))
	}
	if u, _ := d.UsageDaily("", ""); len(u) != 1 {
		t.Fatal(u)
	}
	// An earlier clock must not lower the horizon, and re-reading must not count twice.
	if err := d.Prune(r, base); err != nil {
		t.Fatal(err)
	}
	if _, err := d.w.Exec("DELETE FROM files"); err != nil {
		t.Fatal(err)
	}
	scan(t, d, f)
	if totals(t, d)["moved down"] != "1/1/100" {
		t.Fatal(totals(t, d))
	}
}

func TestDaysFollowTimeZone(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stats.db")
	d, f := open(t, path), newFeed(t)
	f.add("A", "move", 13*60+30, move(0, 1, 1, "a")) // 23:30 UTC
	scan(t, d, f)
	if ts, _ := d.Daily(TotalsFilter{}); len(ts) != 1 || ts[0].Day != "2026-12-01" {
		t.Fatal(ts)
	}
	d.Close()
	if _, err := Open(path, time.UTC); err == nil {
		t.Fatal("changed time zone accepted")
	}
	if _, err := Open(filepath.Join(t.TempDir(), "missing", "stats.db"), time.UTC); err == nil {
		t.Fatal("missing directory created")
	}
	if st, _ := os.Stat(path); st.Mode().Perm() != 0o600 {
		t.Fatal(st.Mode())
	}
}

func snapshot(t *testing.T, rows [][]any) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "state.db")
	st, err := store.Open(p)
	if err != nil {
		t.Fatal(err)
	}
	st.Close()
	db, _ := sql.Open("sqlite", p)
	for _, r := range rows {
		if _, err := db.Exec("INSERT INTO move_history (ts_unix, action, rel_path, src_tier, dst_tier, size_bytes, blake3) VALUES (?,?,?,?,?,?,?)", r...); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec("PRAGMA journal_mode=DELETE"); err != nil {
		t.Fatal(err)
	}
	db.Close()
	b, _ := os.ReadFile(p)
	gz, _ := os.Create(p + ".gz")
	z := gzip.NewWriter(gz)
	_, _ = z.Write(b)
	_ = z.Close()
	_ = gz.Close()
	return p + ".gz"
}

func TestBackfill(t *testing.T) {
	d, f := newDB(t), newFeed(t)
	u := base.Unix()
	old := base.AddDate(-2, 0, 0).Unix()
	rows := [][]any{
		{old, "demote", "ancient", "t0", "t1", 1000, "d0"},
		{u - 100, "demote", "a", "t0", "t1", 10, "d1"}, // one hardlink group
		{u - 99, "demote", "b\xff", "t0", "t1", 10, "d1"},
		{u - 97, "demote", "c", "t0", "t1", 10, "d1"},
		{u - 90, "demote", "a", "t0", "t1", 10, "d1"},    // too late
		{u - 90, "demote", "z1", "t0", "t1", 0, "empty"}, // empty files are not joined
		{u - 90, "demote", "z2", "t0", "t1", 0, "empty"},
		{u - 80, "promote", "p", "gone", "t0", 5, "d2"}, // unknown tier
		{u, "demote", "x", "t0", "t1", 7, "d3"},         // in or after the first recorded run
		{u + 60, "demote", "y", "t0", "t1", 7, "d4"},
	}
	opt := BackfillOptions{Snapshot: snapshot(t, rows), Keep: 365 * 24 * time.Hour, Now: base.Add(time.Hour)}
	if _, err := d.Backfill(opt); err == nil {
		t.Fatal("backfill without a recorded run accepted")
	}
	f.add("A", "run_start", 0, events.RunStart{})
	f.add("A", "move", 1, move(0, 1, 7, "y"))
	f.add("U", "tier_usage", 1, events.TierUsage{Tiers: []tierstat.Tier{{ID: "t0", Rank: 0}, {ID: "t1", Rank: 1}}})
	scan(t, d, f)

	dry := opt
	dry.DryRun = true
	res, err := d.Backfill(dry)
	if err != nil || res.Rows != 8 || res.Moves != 6 || res.Bytes != 1025 || res.UnknownTiers["gone"] != 1 {
		t.Fatalf("%+v %v", res, err)
	}
	if got := totals(t, d)["moved down"]; got != "1/1/7" {
		t.Fatal("dry run changed totals", got)
	}
	opt.Ranks = map[string]int{"gone": 9}
	if _, err := d.Backfill(opt); err != nil {
		t.Fatal(err)
	}
	want := func() {
		t.Helper()
		got := totals(t, d)
		if got["moved down"] != "6/8/1027" || got["moved up"] != "1/1/5" {
			t.Fatal(got)
		}
	}
	want()
	if _, err := d.Backfill(opt); err == nil {
		t.Fatal("second backfill accepted")
	}
	opt.Replace = true
	if _, err := d.Backfill(opt); err != nil {
		t.Fatal(err)
	}
	want()
	ms, _ := d.Moves(MovesFilter{RunID: backfillRun, Limit: 50})
	if len(ms) != 5 { // not the one older than a year
		t.Fatal(len(ms))
	}
	var approx int64
	sum, _ := d.Summary(TotalsFilter{})
	for _, s := range sum {
		approx += s.ApproxMoves
	}
	if approx != 6 {
		t.Fatal(approx)
	}
	// Fewer moves than before must not replace them.
	opt.Snapshot = snapshot(t, rows[:2])
	if _, err := d.Backfill(opt); err == nil {
		t.Fatal("smaller snapshot accepted")
	}
	want()
	// Nothing is left behind.
	var dbPath string
	_ = d.w.QueryRow("SELECT file FROM pragma_database_list WHERE name = 'main'").Scan(&dbPath)
	if left, _ := filepath.Glob(filepath.Join(filepath.Dir(dbPath), ".backfill*")); len(left) != 0 {
		t.Fatal(left)
	}
}

func TestBackfillRefusesLiveDB(t *testing.T) {
	p := filepath.Join(t.TempDir(), "state.db")
	st, err := store.Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := newDB(t).Backfill(BackfillOptions{Snapshot: p, Now: base}); err == nil || !strings.Contains(err.Error(), "in use") {
		t.Fatal(err)
	}
}

func TestAPI(t *testing.T) {
	d, f := newDB(t), newFeed(t)
	s := &Server{DB: d, Dir: f.dir, Interval: time.Second}
	h := s.Handler()
	get := func(path string, code int) map[string]any {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != code {
			t.Fatal(path, w.Code, w.Body)
		}
		if w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Fatal(w.Header())
		}
		m := map[string]any{}
		_ = json.Unmarshal(w.Body.Bytes(), &m)
		return m
	}
	get("/healthz", 503)
	if u := get("/api/v1/usage", 200); u["stale"] != true {
		t.Fatal(u)
	}
	f.add("A", "run_start", 0, events.RunStart{Trigger: "manual"})
	for i := range 5 {
		f.add("A", "move", 0, move(0, 1, int64(i), events.Path(fmt.Sprintf("bad\xff%d", i)))) // all at the same time
	}
	f.add("A", "move", 1, move(1, 0, 9, "up"))
	f.add("U", "tier_usage", 1, events.TierUsage{Tiers: []tierstat.Tier{{ID: "t0", Rank: 0, State: "OK"}, {ID: "dead", Error: "no answer"}}})
	scan(t, d, f)
	s.scanned = time.Now()
	get("/healthz", 200)
	if u := get("/api/v1/usage", 200); len(u["tiers"].([]any)) != 2 || u["ts"] == nil {
		t.Fatal(u)
	}
	// Pages neither repeat nor skip moves with equal times.
	seen := map[float64]bool{}
	path := "/api/v1/moves?direction=down&limit=2"
	for page := 0; ; page++ {
		m := get(path, 200)
		for _, mv := range m["moves"].([]any) {
			id := mv.(map[string]any)["id"].(float64)
			if seen[id] {
				t.Fatal("repeated", id)
			}
			seen[id] = true
		}
		next, ok := m["next"].(string)
		if !ok {
			break
		}
		path = "/api/v1/moves?direction=down&limit=2&before=" + next
	}
	if len(seen) != 5 {
		t.Fatal(seen)
	}
	if m := get("/api/v1/moves?tier=t0&from=2026-11-30&to=2026-11-30&outcome=moved", 200); len(m["moves"].([]any)) != 6 {
		t.Fatal(m)
	}
	get("/api/v1/runs", 200)
	get("/api/v1/status", 200)
	for _, p := range []string{"summary", "matrix", "daily", "usage/daily"} {
		get("/api/v1/"+p+"?from=2026-11-30&to=2026-12-01", 200)
	}
	for _, p := range []string{"moves?limit=0", "moves?limit=501", "moves?before=x", "moves?bogus=1", "summary?from=yesterday", "runs?before=x"} {
		get("/api/v1/"+p, 400)
	}
	for _, p := range []string{"/", "/app.js", "/app.css", "/icon.svg"} {
		get(p, 200)
	}
	for _, p := range []string{"/web/", "/index.htm", "/api/v1/", "/stats.go"} {
		get(p, 404)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", "/api/v1/moves", nil))
	if w.Code != 405 {
		t.Fatal(w.Code)
	}
}

func TestProjection(t *testing.T) {
	d, f := newDB(t), newFeed(t)
	if u, err := d.Usage(base); err != nil || u.Projection != nil {
		t.Fatal(u, err)
	}
	tier := func(projected uint64) []events.ProjectedTier {
		return []events.ProjectedTier{{ID: "t0", TotalBytes: 100, UsedBytes: 80, ProjectedBytes: projected, OutBytes: 80 - projected, MovesOut: 1}}
	}
	f.add("P2", "tier_projection", 60, events.TierProjection{Moves: 1, Bytes: 30, Tiers: tier(50)})
	f.add("P1", "tier_projection", 0, events.TierProjection{Moves: 1, Bytes: 20, Tiers: tier(60)}) // older, read later
	scan(t, d, f)
	u, err := d.Usage(base.Add(2 * time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	p := u.Projection
	if p == nil || p.Stale || p.Bytes != 30 || len(p.Tiers) != 1 || p.Tiers[0].ProjectedBytes != 50 || !p.TS.Equal(base.Add(time.Hour)) {
		t.Fatalf("%+v", p)
	}
	if u, _ := d.Usage(base.Add(6 * time.Hour)); !u.Projection.Stale {
		t.Fatal("not stale")
	}
}

// The reader must understand exactly what the emitter writes.
func TestRealEmitter(t *testing.T) {
	d := newDB(t)
	dir := t.TempDir()
	e := events.New(dir)
	e.Emit(&events.RunStart{Trigger: "manual"})
	e.Emit(&events.RunPlanned{PlannedMoves: 1, Tiers: []events.TierRank{{ID: "t0"}}})
	m := move(0, 1, 4, "ok", "bad\xff")
	e.Emit(&m)
	e.Emit(&events.RunEnd{Status: events.StatusOK, Attempted: 1, Succeeded: 1, BytesMoved: 4})
	e.Emit(&events.TierUsage{Tiers: []tierstat.Tier{{ID: "t0", UsedBytes: 3}}})
	e.Emit(&events.TierProjection{Tiers: []events.ProjectedTier{{ID: "t0", ProjectedBytes: 2}}})
	if err := d.Scan(dir); err != nil {
		t.Fatal(err)
	}
	if n, _ := d.metaInt("bad_lines"); n != 0 {
		t.Fatal(n)
	}
	rs, _ := d.Runs(1<<62, 5)
	ms, _ := d.Moves(MovesFilter{Limit: 5})
	if len(rs) != 1 || rs[0].Status != "ok" || len(ms) != 1 || ms[0].Paths[1] != "bad�" {
		t.Fatalf("%+v %+v", rs, ms)
	}
	if u, _ := d.Usage(time.Now()); u.Projection == nil || u.Projection.Tiers[0].ProjectedBytes != 2 {
		t.Fatalf("%+v", u)
	}
}

func TestBackup(t *testing.T) {
	d, f := newDB(t), newFeed(t)
	f.add("A", "move", 0, move(0, 1, 100, "a"))
	scan(t, d, f)
	dir := t.TempDir()
	for _, n := range []string{"stats-2026-10-01.db", "stats-2026-10-02.db", "stats-2026-11-28.db", "notes.txt"} {
		_ = os.WriteFile(filepath.Join(dir, n), nil, 0o600)
	}
	for range 2 { // the second replaces the first
		p, err := d.Backup(dir, 2, base)
		if err != nil || filepath.Base(p) != "stats-2026-11-30.db" {
			t.Fatal(p, err)
		}
	}
	var got []string
	ents, _ := os.ReadDir(dir)
	for _, e := range ents {
		got = append(got, e.Name())
	}
	if strings.Join(got, " ") != "notes.txt stats-2026-10-01.db stats-2026-11-28.db stats-2026-11-30.db" {
		t.Fatal(got)
	}
	p := filepath.Join(dir, "stats-2026-11-30.db")
	if st, _ := os.Stat(p); st.Mode().Perm() != 0o600 {
		t.Fatal(st.Mode())
	}
	if got := totals(t, open(t, p))["moved down"]; got != "1/1/100" {
		t.Fatal(got)
	}
	if _, err := d.Backup(filepath.Join(dir, "missing"), 2, base); err == nil {
		t.Fatal("missing directory accepted")
	}
}

func TestHostCheck(t *testing.T) {
	s := &Server{DB: newDB(t), Dir: t.TempDir(), Hosts: []string{"stats.example.org", "192.0.2.1"}}
	for host, want := range map[string]int{
		"stats.example.org": 200, "STATS.example.org:8099": 200, "192.0.2.1:8099": 200, "evil.example": 421, "": 421, "xstats.example.org": 421,
	} {
		r := httptest.NewRequest("GET", "/api/v1/status", nil)
		r.Host = host
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		if w.Code != want {
			t.Fatal(host, w.Code)
		}
	}
}

func TestSchemaV1MigrationAndLiveActiveMoves(t *testing.T) {
	// 1. Build a real schema-v1 SQLite database (without peak_concurrency, moves.op, or active_moves) and upgrade it via Open.
	dbPath := filepath.Join(t.TempDir(), "v1-stats.db")
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	v1DDL := `
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;
INSERT INTO meta VALUES ('timezone', 'Europe/Amsterdam');
CREATE TABLE files (name TEXT PRIMARY KEY, inode INTEGER NOT NULL, offset INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE runs (
	run_id TEXT PRIMARY KEY, started INTEGER NOT NULL, ended INTEGER, trigger TEXT NOT NULL DEFAULT '',
	invocation_id TEXT NOT NULL DEFAULT '', filter TEXT NOT NULL DEFAULT '', planned_moves INTEGER,
	planned_bytes INTEGER, plan_ms INTEGER, degraded TEXT NOT NULL DEFAULT '[]', status TEXT NOT NULL,
	stage TEXT NOT NULL DEFAULT '', error TEXT NOT NULL DEFAULT '', exit_code INTEGER,
	attempted INTEGER NOT NULL DEFAULT 0, succeeded INTEGER NOT NULL DEFAULT 0, skipped_open INTEGER NOT NULL DEFAULT 0,
	skipped_other INTEGER NOT NULL DEFAULT 0, failed INTEGER NOT NULL DEFAULT 0, bytes_moved INTEGER NOT NULL DEFAULT 0,
	duration_ms INTEGER
);
INSERT INTO runs (run_id, started, ended, status, attempted, succeeded, bytes_moved, duration_ms)
VALUES ('OLD', 1764496800000, 1764496860000, 'ok', 1, 1, 42, 60000);
CREATE TABLE unit_results (
	run_id TEXT NOT NULL, seq INTEGER NOT NULL, ts INTEGER NOT NULL, invocation_id TEXT NOT NULL,
	service_result TEXT NOT NULL, exit_code TEXT NOT NULL, exit_status TEXT NOT NULL, UNIQUE (run_id, seq)
);
CREATE TABLE moves (
	id INTEGER PRIMARY KEY, run_id TEXT NOT NULL, seq INTEGER NOT NULL, ts INTEGER NOT NULL, day TEXT NOT NULL,
	outcome TEXT NOT NULL, skip TEXT NOT NULL, kind TEXT NOT NULL, reason TEXT NOT NULL, rule TEXT NOT NULL,
	src TEXT NOT NULL, src_rank INTEGER NOT NULL, dst TEXT NOT NULL, dst_rank INTEGER NOT NULL, direction TEXT NOT NULL,
	size INTEGER NOT NULL, paths TEXT NOT NULL, path_count INTEGER NOT NULL, duration_ms INTEGER,
	error TEXT NOT NULL, rescue INTEGER NOT NULL, approx INTEGER NOT NULL, UNIQUE (run_id, seq)
);
INSERT INTO moves (run_id, seq, ts, day, outcome, skip, kind, reason, rule, src, src_rank, dst, dst_rank, direction, size, paths, path_count, error, rescue, approx)
VALUES ('OLD', 1, 1764496830000, '2026-11-30', 'moved', '', 'demote', 'wm', 'r', 'nvme', 0, 't7-pool', 2, 'down', 42, '["old.mkv"]', 1, '', 0, 0);
CREATE TABLE daily (
	day TEXT NOT NULL, outcome TEXT NOT NULL, skip TEXT NOT NULL, kind TEXT NOT NULL, src TEXT NOT NULL, dst TEXT NOT NULL,
	direction TEXT NOT NULL, approx INTEGER NOT NULL, moves INTEGER NOT NULL, names INTEGER NOT NULL, bytes INTEGER NOT NULL,
	PRIMARY KEY (day, outcome, skip, kind, src, dst, direction, approx)
) WITHOUT ROWID;
CREATE TABLE usage (ts INTEGER NOT NULL, tier TEXT NOT NULL, total INTEGER NOT NULL, used INTEGER NOT NULL, state TEXT NOT NULL, PRIMARY KEY (tier, ts)) WITHOUT ROWID;
CREATE TABLE usage_daily (day TEXT NOT NULL, tier TEXT NOT NULL, ts INTEGER NOT NULL, total INTEGER NOT NULL, used INTEGER NOT NULL, PRIMARY KEY (day, tier)) WITHOUT ROWID;
PRAGMA user_version = 1;
`
	if _, err := rawDB.Exec(v1DDL); err != nil {
		t.Fatal(err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatal(err)
	}

	d := open(t, dbPath)
	rs, err := d.Runs(1<<62, 10)
	if err != nil || len(rs) != 1 || rs[0].RunID != "OLD" || rs[0].PeakConcurrency != 0 {
		t.Fatalf("upgraded v1 runs: %+v err=%v", rs, err)
	}

	// 2. Simulate a live concurrent run with 2 parallel move_start events, 1 completion, file replacement re-read, and run_end.
	f := newFeed(t)
	f.add("LIVE", "run_start", 10, events.RunStart{Trigger: "service", InvocationID: "inv2"})
	f.add("LIVE", "run_planned", 11, events.RunPlanned{PlannedMoves: 2, PlannedBytes: 300})
	m1 := move(0, 2, 100, "nvme_to_t7.mkv")
	m1.Op = 1
	m2 := move(1, 3, 200, "ssd_to_nfs.mkv", "bad\xff.mkv")
	m2.Op = 2
	f.add("LIVE", "move_start", 12, events.MoveStart{MoveInfo: m1.MoveInfo})
	f.add("LIVE", "move_start", 12, events.MoveStart{MoveInfo: m2.MoveInfo})
	scan(t, d, f)

	rs, err = d.Runs(1<<62, 10)
	if err != nil || rs[0].RunID != "LIVE" || rs[0].PeakConcurrency != 2 || len(rs[0].ActiveMoves) != 2 {
		t.Fatalf("expected 2 live active moves and PeakConcurrency=2, got %+v err=%v", rs[0], err)
	}
	if rs[0].ActiveMoves[1].Paths[1] != "bad\ufffd.mkv" {
		t.Fatalf("expected invalid UTF-8 sanitized in active_moves, got %+v", rs[0].ActiveMoves[1].Paths)
	}

	// Complete op 1 -> only op 2 must remain in ActiveMoves, and re-reading replaced NDJSON from offset 0 must NOT resurrect op 1!
	f.add("LIVE", "move", 13, m1)
	scan(t, d, f)
	p := filepath.Join(f.dir, "2026-11-30.ndjson")
	b, _ := os.ReadFile(p)
	_ = os.WriteFile(p+".copy", b, 0o640)
	_ = os.Rename(p+".copy", p)
	scan(t, d, f)

	rs, err = d.Runs(1<<62, 10)
	if err != nil || len(rs[0].ActiveMoves) != 1 || rs[0].ActiveMoves[0].Op != 2 || rs[0].PeakConcurrency != 2 {
		t.Fatalf("expected only op=2 active after op=1 completed and file re-read, got %+v err=%v", rs[0], err)
	}

	// Finish run -> ActiveMoves must be empty and PeakConcurrency preserved on finished run.
	f.add("LIVE", "move", 14, m2)
	f.add("LIVE", "run_end", 15, events.RunEnd{Status: events.StatusOK, Stage: "execute", Attempted: 2, Succeeded: 2, BytesMoved: 300, PeakConcurrency: 2, DurationMS: 180000})
	scan(t, d, f)

	rs, err = d.Runs(1<<62, 10)
	if err != nil || rs[0].Status != "ok" || len(rs[0].ActiveMoves) != 0 || rs[0].PeakConcurrency != 2 {
		t.Fatalf("expected finished run with 0 active moves and PeakConcurrency=2, got %+v err=%v", rs[0], err)
	}
}

func TestPlanProgressShownWhilePlanning(t *testing.T) {
	d, f := newDB(t), newFeed(t)
	f.add("P", "run_start", 0, events.RunStart{Trigger: "service", InvocationID: "ip"})
	f.add("P", "plan_progress", 1, events.PlanProgress{Phase: events.PlanScanning, ElapsedMS: 60000,
		Tiers: []events.PlanTierProgress{{ID: "nfs", Phase: events.TierScanning, Files: 10, Workers: 16,
			Busy: []events.PlanWorker{{Dir: "/mnt/nfs/a", ForMS: 5}}}}})
	f.add("P", "plan_progress", 2, events.PlanProgress{Phase: events.PlanScanning, ElapsedMS: 120000,
		Tiers: []events.PlanTierProgress{{ID: "nfs", Phase: events.TierScanning, Files: 20, Workers: 16}}})
	scan(t, d, f)
	planning := func() map[string]any {
		t.Helper()
		rs, err := d.Runs(1<<62, 10)
		if err != nil || len(rs) != 1 {
			t.Fatalf("runs %+v %v", rs, err)
		}
		if rs[0].Planning == nil {
			return nil
		}
		var m map[string]any
		if err := json.Unmarshal(rs[0].Planning, &m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	if m := planning(); m == nil || m["seq"] != float64(3) || m["tiers"].([]any)[0].(map[string]any)["files"] != float64(20) {
		t.Fatalf("latest progress %v", m)
	}
	// Re-reading the file from the start keeps the latest.
	p := filepath.Join(f.dir, "2026-11-30.ndjson")
	b, _ := os.ReadFile(p)
	_ = os.WriteFile(p+".new", b, 0o640)
	_ = os.Rename(p+".new", p)
	scan(t, d, f)
	if m := planning(); m == nil || m["seq"] != float64(3) {
		t.Fatalf("after re-read %v", m)
	}
	f.add("P", "run_planned", 3, events.RunPlanned{PlannedMoves: 1, PlannedBytes: 5, PlanMS: 180000, PassesMS: 4000,
		Scan: []events.TierScan{{ID: "nfs", Files: 30, Dirs: 3, ScanMS: 170000, GroupMS: 2000}}})
	f.add("P", "plan_progress", 3, events.PlanProgress{Phase: events.PlanPlanning}) // late: ignored
	scan(t, d, f)
	if m := planning(); m != nil {
		t.Fatalf("progress after run_planned: %v", m)
	}
	rs, _ := d.Runs(1<<62, 10)
	if len(rs[0].Scan) != 1 || rs[0].Scan[0] != (events.TierScan{ID: "nfs", Files: 30, Dirs: 3, ScanMS: 170000, GroupMS: 2000}) ||
		rs[0].PassesMS == nil || *rs[0].PassesMS != 4000 {
		t.Fatalf("scan times %+v passes %v", rs[0].Scan, rs[0].PassesMS)
	}
	if bad, _ := d.metaInt("bad_lines"); bad != 0 {
		t.Fatalf("bad lines %d", bad)
	}
}
