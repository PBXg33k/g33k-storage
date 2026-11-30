package events

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

var day = time.Date(2026, 11, 30, 23, 59, 0, 0, time.UTC)

func emitter(t *testing.T) *Emitter {
	e := New(t.TempDir())
	e.now = func() time.Time { return day }
	return e
}

func lines(t *testing.T, e *Emitter, name string) []map[string]any {
	t.Helper()
	f, err := os.Open(filepath.Join(e.dir, name))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []map[string]any
	for sc := bufio.NewScanner(f); sc.Scan(); {
		var m map[string]any
		if json.Unmarshal(sc.Bytes(), &m) == nil {
			out = append(out, m)
		}
	}
	return out
}

func TestDisabledEmitter(t *testing.T) {
	New("").Emit(&RunStart{})
}

func TestEmitHeaderAndRotation(t *testing.T) {
	old := syscall.Umask(0o077)
	defer syscall.Umask(old)
	e := emitter(t)
	e.Emit(&Move{MoveInfo: MoveInfo{Kind: "demote", Src: "a", Dst: "b", DstRank: 1}})
	e.now = func() time.Time { return day.Add(2 * time.Minute) }
	e.Emit(&RunEnd{Status: StatusOK})
	a, b := lines(t, e, "2026-11-30.ndjson"), lines(t, e, "2026-12-01.ndjson")
	if len(a) != 1 || len(b) != 1 || a[0]["type"] != "move" || a[0]["kind"] != "demote" || a[0]["seq"] != 1.0 ||
		b[0]["seq"] != 2.0 || a[0]["run_id"] != b[0]["run_id"] || a[0]["v"] != 1.0 || a[0]["ts"] != "2026-11-30T23:59:00Z" {
		t.Fatal(a, b)
	}
	st, _ := os.Stat(filepath.Join(e.dir, "2026-11-30.ndjson"))
	if st.Mode().Perm() != 0o640 {
		t.Fatal(st.Mode())
	}
}

func TestPathEncoding(t *testing.T) {
	for _, p := range []Path{"plain", "näme\n\"q\"", "bad\xff\xfe.mkv", `{"b64":"eA=="}`} {
		b, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		var got Path
		if err := json.Unmarshal(b, &got); err != nil || got != p {
			t.Fatalf("%q -> %s -> %q (%v)", p, b, got, err)
		}
	}
}

func TestTornLineIsTerminated(t *testing.T) {
	e := emitter(t)
	p := filepath.Join(e.dir, "2026-11-30.ndjson")
	if err := os.WriteFile(p, []byte(`{"v":1,"type":"mo`), 0o640); err != nil {
		t.Fatal(err)
	}
	e.Emit(&RunStart{})
	if got := lines(t, e, "2026-11-30.ndjson"); len(got) != 1 || got[0]["type"] != "run_start" {
		t.Fatal(got)
	}
}

func TestMissingDirIsNotCreatedAndRecovers(t *testing.T) {
	e := emitter(t)
	dir := e.dir
	e.dir = filepath.Join(dir, "missing")
	e.Emit(&RunStart{})
	e.Emit(&RunStart{})
	if _, err := os.Stat(e.dir); !os.IsNotExist(err) {
		t.Fatal("directory must not be created")
	}
	_ = os.Mkdir(e.dir, 0o750)
	e.Emit(&RunEnd{})
	if got := lines(t, e, "2026-11-30.ndjson"); len(got) != 1 || got[0]["seq"] != 3.0 {
		t.Fatal(got)
	}
}

func TestDoesNotFollowSymlinkOrBlockOnFIFO(t *testing.T) {
	e := emitter(t)
	p := filepath.Join(e.dir, "2026-11-30.ndjson")
	target := filepath.Join(e.dir, "target")
	_ = os.WriteFile(target, nil, 0o600)
	_ = os.Symlink(target, p)
	e.Emit(&RunStart{})
	_ = os.Remove(p)
	_ = syscall.Mkfifo(p, 0o600)
	e.Emit(&RunStart{})
	if b, _ := os.ReadFile(target); len(b) != 0 {
		t.Fatal("symlink followed")
	}
}

func TestConcurrentWritersKeepLinesIntact(t *testing.T) {
	dir := t.TempDir()
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e := New(dir)
			e.now = func() time.Time { return day }
			for range 100 {
				e.Emit(&MoveFailed{Error: strings.Repeat("x", 9000)})
			}
		}()
	}
	wg.Wait()
	if got := lines(t, &Emitter{dir: dir}, "2026-11-30.ndjson"); len(got) != 800 {
		t.Fatal(len(got))
	}
}

func TestPrune(t *testing.T) {
	dir := t.TempDir()
	for _, n := range []string{"2026-08-31.ndjson", "2026-09-01.ndjson", "2026-11-30.ndjson", "2020-01-01.txt", "x2020-01-01.ndjson"} {
		_ = os.WriteFile(filepath.Join(dir, n), nil, 0o600)
	}
	_ = os.Mkdir(filepath.Join(dir, "2020-01-01.ndjson"), 0o700)
	if err := Prune(dir, 90, day); err != nil {
		t.Fatal(err)
	}
	ents, _ := os.ReadDir(dir)
	var got []string
	for _, e := range ents {
		got = append(got, e.Name())
	}
	if want := "[2020-01-01.ndjson 2020-01-01.txt 2026-09-01.ndjson 2026-11-30.ndjson x2020-01-01.ndjson]"; fmt.Sprint(got) != want {
		t.Fatal(got)
	}
}
