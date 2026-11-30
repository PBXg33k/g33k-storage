package main

import (
	"bytes"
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
mover: {min_file_age_minutes: 1, verify_blake3: true}
`, e.root, e.extra)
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
}

func TestRunTerm(t *testing.T) {
	e := newEnv(t, 400, 512<<10)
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
