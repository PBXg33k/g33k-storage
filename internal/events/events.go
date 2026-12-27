// Package events appends what g33k-storage does to daily NDJSON files, for other programs to read.
//
// Recording is best effort: a failure is logged once and never affects the caller. The directory is
// never created, so an unmounted filesystem cannot redirect events to the one below it. Create it with
// the setgid bit (mode 2750) to give a reader group access to the files.
package events

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"time"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

const Version = 1

// Header identifies an event. (RunID, Seq) is unique, so readers can safely re-read files.
type Header struct {
	V     int       `json:"v"`
	TS    time.Time `json:"ts"`
	Type  string    `json:"type"`
	RunID string    `json:"run_id"`
	Seq   int64     `json:"seq"`
}

func (h *Header) header() *Header { return h }

// Event is implemented by the types below.
type Event interface {
	header() *Header
	eventType() string
}

// Path encodes as a JSON string, or as {"b64": "..."} when it is not valid UTF-8, which JSON strings
// cannot represent.
type Path string

func (p Path) MarshalJSON() ([]byte, error) {
	if utf8.ValidString(string(p)) {
		return json.Marshal(string(p))
	}
	return json.Marshal(struct {
		B64 []byte `json:"b64"`
	}{[]byte(p)})
}

func (p *Path) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		*p = Path(s)
		return nil
	}
	var enc struct {
		B64 []byte `json:"b64"`
	}
	if err := json.Unmarshal(b, &enc); err != nil {
		return err
	}
	*p = Path(enc.B64)
	return nil
}

type RunStart struct {
	Header
	PID          int    `json:"pid"`
	Trigger      string `json:"trigger"` // service or manual
	InvocationID string `json:"invocation_id,omitempty"`
	Filter       string `json:"filter,omitempty"`
}

type TierRank struct {
	ID   string `json:"id"`
	Rank int    `json:"rank"`
}

type RunPlanned struct {
	Header
	PlannedMoves  int        `json:"planned_moves"`
	PlannedBytes  uint64     `json:"planned_bytes"`
	PlanMS        int64      `json:"plan_ms"`
	Tiers         []TierRank `json:"tiers"`
	DegradedTiers []string   `json:"degraded_tiers,omitempty"`
}

// MoveInfo describes one move. Hardlinked names move together and share one event.
type MoveInfo struct {
	Op      int    `json:"op,omitempty"` // 1-based move index within the run, matching move_start to its outcome
	Kind    string `json:"kind"`
	Reason  string `json:"reason"`
	Rule    string `json:"rule"`
	Src     string `json:"src"`
	SrcRank int    `json:"src_rank"` // ranks as configured at the time; -1 if unknown
	Dst     string `json:"dst"`
	DstRank int    `json:"dst_rank"`
	Size    int64  `json:"size"`
	Paths   []Path `json:"paths"`
	Rescue  bool   `json:"rescue,omitempty"` // copied off a read-only tier, the source remains
}

type MoveStart struct {
	Header
	MoveInfo
}

type Move struct {
	Header
	MoveInfo
	DurationMS int64 `json:"duration_ms"`
}

type MoveFailed struct {
	Header
	MoveInfo
	DurationMS int64  `json:"duration_ms"`
	Error      string `json:"error"`
}

const (
	SkipOpen            = "open"
	SkipTierUnavailable = "tier_unavailable"
	SkipStopped         = "stopped"  // copy aborted by SIGTERM or SIGINT
	SkipNoSpace         = "no_space" // destination headroom was not freed because an earlier drain move failed or was skipped
)

type MoveSkipped struct {
	Header
	MoveInfo
	Skip string `json:"skip"`
}

const (
	StatusOK        = "ok"
	StatusPartial   = "partial" // some moves failed
	StatusFailed    = "failed"
	StatusCancelled = "cancelled"
	StatusDrained   = "drained"
	// StatusTimeLimit: the run reached mover.max_run_duration with planned moves left. It finished the moves in
	// progress and started no more; the backlog is left for the next run.
	StatusTimeLimit = "time_limit"
)

type RunEnd struct {
	Header
	Status          string `json:"status"`
	Stage           string `json:"stage"` // last stage reached: open_db, plan, execute
	Error           string `json:"error,omitempty"`
	ExitCode        int    `json:"exit_code"`
	Attempted       int    `json:"attempted"`
	Succeeded       int    `json:"succeeded"`
	SkippedOpen     int    `json:"skipped_open"`
	SkippedOther    int    `json:"skipped_other"`
	Failed          int    `json:"failed"`
	BytesMoved      uint64 `json:"bytes_moved"`
	PeakConcurrency int    `json:"peak_concurrency,omitempty"`
	DurationMS      int64  `json:"duration_ms"`
	// NotStarted counts the planned moves a drained or time-limited run left for the next run.
	NotStarted int `json:"not_started,omitempty"`
}

// UnitResult is written by a service's ExecStopPost. It covers failures that happen before a run can
// record anything, and kills.
type UnitResult struct {
	Header
	InvocationID  string `json:"invocation_id"`
	ServiceResult string `json:"service_result"`
	ExitCode      string `json:"exit_code"`
	ExitStatus    string `json:"exit_status"`
}

type TierUsage struct {
	Header
	Tiers   any           `json:"tiers"`
	StateDB *StateDBUsage `json:"state_db,omitempty"`
}

// StateDBUsage is the file system holding the live state DB (a tmpfs on sm1). Snapshots stage a copy of
// the DB there, so a copy left behind by a killed snapshot can fill it and fail every DB writer.
type StateDBUsage struct {
	Path       string `json:"path"`
	TotalBytes uint64 `json:"total_bytes"`
	UsedBytes  uint64 `json:"used_bytes"`
	DBBytes    uint64 `json:"db_bytes"`    // state.db with its -wal and -shm
	Stages     int    `json:"stages"`      // snapshot/restore staging copies, in progress or left over
	StageBytes uint64 `json:"stage_bytes"` // their size
}

// TierProjection is where each tier ends up once every pending move is done: a plan of the whole backlog,
// without the per-run limits. It is written by its own timer, not by the mover.
type TierProjection struct {
	Header
	PlanMS        int64           `json:"plan_ms"`
	Moves         int             `json:"moves"`
	Bytes         uint64          `json:"bytes"`
	Filter        string          `json:"filter,omitempty"`
	DegradedTiers []string        `json:"degraded_tiers,omitempty"`
	Tiers         []ProjectedTier `json:"tiers"` // tiers that could be inspected
}

type ProjectedTier struct {
	ID             string `json:"id"`
	Rank           int    `json:"rank"`
	TotalBytes     uint64 `json:"total_bytes"`
	UsedBytes      uint64 `json:"used_bytes"`      // when planned
	ProjectedBytes uint64 `json:"projected_bytes"` // used once every move is done
	InBytes        uint64 `json:"in_bytes"`
	OutBytes       uint64 `json:"out_bytes"` // bytes freed: a copy off a read-only tier frees nothing
	MovesIn        int    `json:"moves_in"`
	MovesOut       int    `json:"moves_out"`
}

func (*RunStart) eventType() string       { return "run_start" }
func (*RunPlanned) eventType() string     { return "run_planned" }
func (*MoveStart) eventType() string      { return "move_start" }
func (*Move) eventType() string           { return "move" }
func (*MoveFailed) eventType() string     { return "move_failed" }
func (*MoveSkipped) eventType() string    { return "move_skipped" }
func (*RunEnd) eventType() string         { return "run_end" }
func (*UnitResult) eventType() string     { return "unit_result" }
func (*TierUsage) eventType() string      { return "tier_usage" }
func (*TierProjection) eventType() string { return "tier_projection" }

// Emitter records the events of one process. A nil Emitter records nothing.
type Emitter struct {
	dir    string
	runID  string
	now    func() time.Time
	mu     sync.Mutex
	seq    int64
	warned bool
}

// New returns nil, which is valid to use, when dir is empty.
func New(dir string) *Emitter {
	if dir == "" {
		return nil
	}
	return &Emitter{dir: dir, runID: rand.Text(), now: time.Now}
}

func (e *Emitter) Emit(ev Event) {
	if e == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.seq++
	*ev.header() = Header{V: Version, TS: e.now().UTC(), Type: ev.eventType(), RunID: e.runID, Seq: e.seq}
	if err := e.write(ev); err != nil && !e.warned {
		e.warned = true
		log.Printf("[events] WARNING: cannot record events, continuing without (reported once): %v", err)
	}
}

func (e *Emitter) write(ev Event) error {
	line, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	name := filepath.Join(e.dir, ev.header().TS.Format(time.DateOnly)+".ndjson")
	// Opened per event, so a removed or replaced directory is noticed.
	f, err := os.OpenFile(name, os.O_RDWR|os.O_APPEND|os.O_CREATE|unix.O_NOFOLLOW, 0o640)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file", name)
	}
	buf := append(line, '\n')
	if st.Size() == 0 {
		if err := f.Chmod(0o640); err != nil { // regardless of umask
			return err
		}
	} else {
		// Terminate a line cut short by an earlier failed write.
		last := make([]byte, 1)
		if _, err := f.ReadAt(last, st.Size()-1); err != nil {
			return err
		}
		if last[0] != '\n' {
			buf = append([]byte{'\n'}, buf...)
		}
	}
	if _, err := f.Write(buf); err != nil {
		return err
	}
	return f.Close()
}

var fileName = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2})\.ndjson$`)

// Prune removes event files more than keepDays days old. Other files are never touched.
func Prune(dir string, keepDays int, now time.Time) error {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	cutoff := now.UTC().AddDate(0, 0, -keepDays).Format(time.DateOnly)
	for _, ent := range ents {
		m := fileName.FindStringSubmatch(ent.Name())
		if m == nil || m[1] >= cutoff || !ent.Type().IsRegular() {
			continue
		}
		if err := os.Remove(filepath.Join(dir, ent.Name())); err != nil {
			return err
		}
	}
	return nil
}
