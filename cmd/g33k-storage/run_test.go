package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The test binary doubles as g33k-storage, so signals and exit codes are tested on a real process.
func TestMain(m *testing.M) {
	if os.Getenv("G33K_TEST_MAIN") == "1" {
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type env struct {
	t             *testing.T
	root, cfg     string
	marker, extra string
	moverExtra    string // more mover settings, each starting with ", "
}

// newEnv has n files on tier slow that policy moves to tier fast.
func newEnv(t *testing.T, n, size int) *env {
	t.Helper()
	root := t.TempDir()
	e := &env{t: t, root: root, cfg: filepath.Join(root, "c.yaml"), marker: filepath.Join(root, "drained")}
	for _, d := range []string{"fast/storage", "slow/storage"} {
		if err := os.MkdirAll(filepath.Join(root, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	old := time.Now().Add(-48 * time.Hour)
	blob := bytes.Repeat([]byte("x"), size)
	for i := range n {
		p := filepath.Join(root, "slow/storage", fmt.Sprintf("f%04d.bin", i))
		if err := os.WriteFile(p, blob, 0o644); err != nil {
			t.Fatal(err)
		}
		_ = os.Chtimes(p, old, old)
	}
	e.write()
	return e
}

func (e *env) write() {
	e.t.Helper()
	yaml := fmt.Sprintf(`merged_mount: %[1]s/merged
database_path: %[1]s/state.db
lock_path: %[1]s/mover.lock
%[2]stiers:
  - {id: fast, rank: 0, mount_point: %[1]s/fast, fs_type: ext4, require_mount_point: false, high_watermark_pct: 99.9, low_watermark_pct: 99.0}
  - {id: slow, rank: 1, mount_point: %[1]s/slow, fs_type: ext4, require_mount_point: false, high_watermark_pct: 99.9, low_watermark_pct: 99.0}
rules:
  - {name: up, extensions: [.bin], min_tier_rank: 0, max_tier_rank: 0}
heat: {half_life_hours: 168}
mover: {min_file_age_minutes: 1, verify_blake3: true%[3]s}
`, e.root, e.extra, e.moverExtra)
	if err := os.WriteFile(e.cfg, []byte(yaml), 0o644); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) start(args ...string) (*exec.Cmd, *bytes.Buffer) {
	e.t.Helper()
	cmd := exec.Command(os.Args[0], args...)
	cmd.Env = append(os.Environ(), "G33K_TEST_MAIN=1")
	out := &bytes.Buffer{}
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Start(); err != nil {
		e.t.Fatal(err)
	}
	return cmd, out
}

func (e *env) enableEvents() {
	e.t.Helper()
	if err := os.Mkdir(filepath.Join(e.root, "events"), 0o755); err != nil {
		e.t.Fatal(err)
	}
	e.extra = fmt.Sprintf("events: {dir: %s/events}\n", e.root)
	e.write()
}

func (e *env) events() (byType map[string][]map[string]any) {
	e.t.Helper()
	byType = map[string][]map[string]any{}
	files, _ := filepath.Glob(filepath.Join(e.root, "events", "*.ndjson"))
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			e.t.Fatal(err)
		}
		for _, l := range strings.Split(strings.TrimSpace(string(b)), "\n") {
			var m map[string]any
			if err := json.Unmarshal([]byte(l), &m); err != nil {
				e.t.Fatalf("%v: %s", err, l)
			}
			byType[m["type"].(string)] = append(byType[m["type"].(string)], m)
		}
	}
	return byType
}

func (e *env) runWait(args ...string) (int, string) {
	e.t.Helper()
	cmd, out := e.start(args...)
	return exitCode(cmd.Wait()), out.String()
}

// wantEnd asserts exactly one start and one end with the given status and stage.
func (e *env) wantEnd(status, stage string) map[string]any {
	e.t.Helper()
	ev := e.events()
	if len(ev["run_start"]) != 1 || len(ev["run_end"]) != 1 {
		e.t.Fatalf("events: %v", ev)
	}
	end := ev["run_end"][0]
	if end["status"] != status || end["stage"] != stage || end["run_id"] != ev["run_start"][0]["run_id"] {
		e.t.Fatalf("run_end: %v", end)
	}
	return end
}

func (e *env) count(tier string) int {
	m, _ := filepath.Glob(filepath.Join(e.root, tier, "storage", "*.bin"))
	return len(m)
}

func (e *env) leftovers() []string {
	m, _ := filepath.Glob(filepath.Join(e.root, "*", "storage", ".g33k-tmp-*"))
	return m
}

func (e *env) waitMoved(n int) {
	e.t.Helper()
	for range 2000 {
		if e.count("fast") >= n {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	e.t.Fatal("no moves happened")
}

func exitCode(err error) int {
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	return 0
}

func TestRunDrain(t *testing.T) {
	e := newEnv(t, 400, 512<<10)
	e.enableEvents()
	cmd, out := e.start("run", "--config", e.cfg, "--drain-marker", e.marker)
	e.waitMoved(1)
	_ = cmd.Process.Signal(syscall.SIGUSR1)
	if code := exitCode(cmd.Wait()); code != 0 {
		t.Fatalf("exit %d\n%s", code, out)
	}
	moved, left := e.count("fast"), e.count("slow")
	if moved+left != 400 || left == 0 || len(e.leftovers()) != 0 {
		t.Fatalf("moved=%d left=%d leftovers=%v", moved, left, e.leftovers())
	}
	if _, err := os.Stat(e.marker); err != nil {
		t.Fatal(err)
	}
	if s := out.String(); !strings.Contains(s, "drained:") || !strings.Contains(s, fmt.Sprintf("done: attempted=%d succeeded=%d", moved, moved)) {
		t.Fatal(s)
	}
	end := e.wantEnd("drained", "execute")
	if int(end["succeeded"].(float64)) != moved || len(e.events()["move"]) != moved {
		t.Fatalf("moved=%d end=%v", moved, end)
	}
}

func TestRunTerm(t *testing.T) {
	e := newEnv(t, 400, 512<<10)
	e.enableEvents()
	cmd, out := e.start("run", "--config", e.cfg, "--drain-marker", e.marker)
	e.waitMoved(1)
	_ = cmd.Process.Signal(syscall.SIGTERM)
	if code := exitCode(cmd.Wait()); code != 1 {
		t.Fatalf("exit %d\n%s", code, out)
	}
	if e.count("fast")+e.count("slow") != 400 || e.count("slow") == 0 || len(e.leftovers()) != 0 {
		t.Fatalf("leftovers=%v", e.leftovers())
	}
	if _, err := os.Stat(e.marker); err == nil {
		t.Fatal("SIGTERM must not create the drain marker")
	}
	if !strings.Contains(out.String(), "stopped: attempted=") {
		t.Fatal(out)
	}
	e.wantEnd("cancelled", "execute")
	if n := len(e.events()["move"]); n != e.count("fast") {
		t.Fatalf("%d events, %d moved", n, e.count("fast"))
	}
}

func TestRunDrainThenTerm(t *testing.T) {
	// One file large enough that the copy is still running when both signals arrive.
	e := newEnv(t, 0, 0)
	big := filepath.Join(e.root, "slow/storage/big.bin")
	if err := os.WriteFile(big, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(big, 1<<30); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-48 * time.Hour)
	_ = os.Chtimes(big, old, old)
	cmd, out := e.start("run", "--config", e.cfg, "--drain-marker", e.marker)
	for range 2000 {
		if len(e.leftovers()) > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	_ = cmd.Process.Signal(syscall.SIGUSR1)
	for range 1000 {
		if _, err := os.Stat(e.marker); err == nil {
			break
		}
		time.Sleep(time.Millisecond)
	}
	_ = cmd.Process.Signal(syscall.SIGTERM)
	if code := exitCode(cmd.Wait()); code != 1 {
		t.Fatalf("exit %d\n%s", code, out)
	}
	if e.count("slow") != 1 || e.count("fast") != 0 || len(e.leftovers()) != 0 {
		t.Fatalf("source must be untouched, leftovers=%v", e.leftovers())
	}
	if _, err := os.Stat(e.marker); err != nil {
		t.Fatal("marker must survive escalation")
	}
}

func TestRunDrainKeepsFailureExitCode(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read everything")
	}
	e := newEnv(t, 400, 512<<10)
	for i := 0; i < 400; i += 2 { // half of the files fail
		if err := os.Chmod(filepath.Join(e.root, "slow/storage", fmt.Sprintf("f%04d.bin", i)), 0); err != nil {
			t.Fatal(err)
		}
	}
	cmd, out := e.start("run", "--config", e.cfg)
	e.waitMoved(30)
	_ = cmd.Process.Signal(syscall.SIGUSR1)
	if code := exitCode(cmd.Wait()); code != 1 || !strings.Contains(out.String(), "drained:") {
		t.Fatalf("exit %d\n%s", code, out)
	}
	if _, err := os.Stat(e.marker); err == nil {
		t.Fatal("marker without --drain-marker")
	}
}

func TestRunFullLeavesNoMarker(t *testing.T) {
	e := newEnv(t, 3, 100)
	cmd, out := e.start("run", "--config", e.cfg, "--drain-marker", e.marker)
	if code := exitCode(cmd.Wait()); code != 0 || e.count("fast") != 3 {
		t.Fatalf("exit %d\n%s", code, out)
	}
	if _, err := os.Stat(e.marker); err == nil {
		t.Fatal("marker after a full run")
	}
}

func TestRunEvents(t *testing.T) {
	e := newEnv(t, 3, 100)
	e.enableEvents()
	if err := os.Link(filepath.Join(e.root, "slow/storage/f0000.bin"), filepath.Join(e.root, "slow/storage/bad\xff.bin")); err != nil {
		t.Fatal(err)
	}
	if code, out := e.runWait("run", "--config", e.cfg); code != 0 {
		t.Fatal(out)
	}
	e.wantEnd("ok", "execute")
	ev := e.events()
	if len(ev["move"]) != 3 {
		t.Fatalf("hardlinks must share one event: %v", ev["move"])
	}
	linked := 0
	for _, m := range ev["move"] {
		if m["kind"] != "policy-align" || m["src"] != "slow" || m["src_rank"] != 1.0 || m["dst_rank"] != 0.0 || m["size"] != 100.0 || m["rule"] != "up" {
			t.Fatal(m)
		}
		if ps := m["paths"].([]any); len(ps) == 2 {
			linked++
			b, _ := json.Marshal(ps)
			if !strings.Contains(string(b), `{"b64":"`) {
				t.Fatalf("%s", b)
			}
		}
	}
	if p := ev["run_planned"]; linked != 1 || len(p) != 1 || p[0]["planned_moves"] != 3.0 || ev["run_start"][0]["trigger"] != "manual" {
		t.Fatal(ev)
	}
}

func TestRunEventsFailedAndSkipped(t *testing.T) {
	e := newEnv(t, 3, 100)
	e.enableEvents()
	// A directory on the destination that shares the name makes the move fail.
	if err := os.Mkdir(filepath.Join(e.root, "fast/storage/f0001.bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	open, err := os.Open(filepath.Join(e.root, "slow/storage/f0002.bin"))
	if err != nil {
		t.Fatal(err)
	}
	defer open.Close()
	if code, out := e.runWait("run", "--config", e.cfg); code != 1 {
		t.Fatal(out)
	}
	e.wantEnd("partial", "execute")
	ev := e.events()
	if len(ev["move"]) != 1 || len(ev["move_failed"]) != 1 || len(ev["move_skipped"]) != 1 || ev["move_skipped"][0]["skip"] != "open" ||
		!strings.Contains(ev["move_failed"][0]["error"].(string), "already exists") {
		t.Fatal(ev)
	}
}

func TestRunEventsEarlyFailures(t *testing.T) {
	t.Run("lock held", func(t *testing.T) {
		e := newEnv(t, 1, 100)
		e.enableEvents()
		f, err := os.Create(filepath.Join(e.root, "mover.lock"))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
			t.Fatal(err)
		}
		if code, out := e.runWait("run", "--config", e.cfg); code != 1 {
			t.Fatal(out)
		}
		e.wantEnd("failed", "execute")
	})
	t.Run("corrupt db", func(t *testing.T) {
		e := newEnv(t, 1, 100)
		e.enableEvents()
		if err := os.WriteFile(filepath.Join(e.root, "state.db"), bytes.Repeat([]byte("junk"), 4096), 0o644); err != nil {
			t.Fatal(err)
		}
		if code, out := e.runWait("run", "--config", e.cfg); code != 1 {
			t.Fatal(out)
		}
		e.wantEnd("failed", "open_db")
	})
	t.Run("dry run", func(t *testing.T) {
		e := newEnv(t, 1, 100)
		e.enableEvents()
		if code, out := e.runWait("run", "--dry-run", "--config", e.cfg); code != 0 {
			t.Fatal(out)
		}
		if ev := e.events(); len(ev) != 0 {
			t.Fatal(ev)
		}
	})
	t.Run("missing dir", func(t *testing.T) {
		e := newEnv(t, 5, 100)
		e.enableEvents()
		_ = os.Remove(filepath.Join(e.root, "events"))
		code, out := e.runWait("run", "--config", e.cfg)
		if code != 0 || e.count("fast") != 5 || strings.Count(out, "[events]") != 1 {
			t.Fatal(code, out)
		}
	})
}

func TestEventsCommands(t *testing.T) {
	e := newEnv(t, 0, 0)
	e.enableEvents()
	stale := filepath.Join(e.root, "events/2020-01-01.ndjson")
	_ = os.WriteFile(stale, nil, 0o640)
	if code, out := e.runWait("events", "usage", "--config", e.cfg); code != 0 {
		t.Fatal(out)
	}
	if _, err := os.Stat(stale); err == nil {
		t.Fatal("not pruned")
	}
	t.Setenv("SERVICE_RESULT", "oom-kill")
	t.Setenv("INVOCATION_ID", "abc")
	if code, out := e.runWait("events", "unit-result", "--dir", filepath.Join(e.root, "events")); code != 0 {
		t.Fatal(out)
	}
	ev := e.events()
	if len(ev["tier_usage"]) != 1 || len(ev["tier_usage"][0]["tiers"].([]any)) != 2 || ev["unit_result"][0]["service_result"] != "oom-kill" {
		t.Fatal(ev)
	}
	code, out := e.runWait("status", "--json", "--config", e.cfg)
	var stats []map[string]any
	if err := json.Unmarshal([]byte(out), &stats); err != nil || code != 0 || len(stats) != 2 || stats[0]["id"] != "fast" {
		t.Fatal(err, out)
	}
}

func TestRunConcurrencyFlag(t *testing.T) {
	e := newEnv(t, 2, 128)
	if code, out := e.runWait("run", "--config", e.cfg, "--concurrency", "-1"); code != 1 || !strings.Contains(out, "max_concurrent_moves") {
		t.Fatalf("expected flag error for --concurrency -1, got code=%d out=%s", code, out)
	}
	if code, out := e.runWait("run", "--config", e.cfg, "--concurrency", "2"); code != 0 || e.count("fast") != 2 {
		t.Fatalf("expected clean run with --concurrency 2, got code=%d out=%s", code, out)
	}
}

func TestRunTimeLimit(t *testing.T) {
	e := newEnv(t, 400, 512<<10)
	e.enableEvents()
	e.moverExtra = ", max_run_duration: 1ms"
	e.write()
	code, out := e.runWait("run", "--config", e.cfg, "--drain-marker", e.marker)
	if code != 0 {
		t.Fatalf("exit %d\n%s", code, out)
	}
	moved, left := e.count("fast"), e.count("slow")
	if moved+left != 400 || left == 0 || len(e.leftovers()) != 0 {
		t.Fatalf("moved=%d left=%d leftovers=%v", moved, left, e.leftovers())
	}
	if _, err := os.Stat(e.marker); err == nil {
		t.Fatal("the time limit must not leave the drain marker: the post-run steps still run")
	}
	if !strings.Contains(out, "time limit: mover.max_run_duration 1ms reached") {
		t.Fatal(out)
	}
	end := e.wantEnd("time_limit", "execute")
	if int(end["succeeded"].(float64)) != moved || int(end["not_started"].(float64)) != left {
		t.Fatalf("moved=%d left=%d end=%v", moved, left, end)
	}
}

func TestRunTimeLimitNotReached(t *testing.T) {
	e := newEnv(t, 3, 100)
	e.enableEvents()
	e.moverExtra = ", max_run_duration: 1h"
	e.write()
	if code, out := e.runWait("run", "--config", e.cfg); code != 0 || e.count("fast") != 3 {
		t.Fatalf("exit %d\n%s", code, out)
	}
	if end := e.wantEnd("ok", "execute"); end["not_started"] != nil {
		t.Fatalf("end=%v", end)
	}
}
