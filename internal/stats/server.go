package stats

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

//go:embed web
var web embed.FS

// Group is a set of tiers on one shared capacity, whose own totals mean nothing.
type Group struct {
	Name  string   `json:"name"`
	Tiers []string `json:"tiers"`
}

// Server ingests events and serves the API. It has no access control of its own and shows file names:
// put it behind an authenticating proxy.
type Server struct {
	DB        *DB
	Dir       string // events directory
	Interval  time.Duration
	Retention Retention
	Groups    []Group
	Hosts     []string // accepted host names; all if empty

	mu       sync.Mutex
	scanned  time.Time // last successful scan
	scanErr  string
	pruneErr string
}

const pruneInterval = time.Hour

// Ingest scans until ctx ends. Errors are logged when they change, and retried.
func (s *Server) Ingest(ctx context.Context) {
	var pruned time.Time
	for {
		err := s.DB.Scan(s.Dir)
		s.report(&s.scanErr, "ingest", err)
		if err == nil {
			s.mu.Lock()
			s.scanned = time.Now()
			s.mu.Unlock()
		}
		if time.Since(pruned) >= pruneInterval {
			s.report(&s.pruneErr, "prune", s.DB.Prune(s.Retention, time.Now()))
			pruned = time.Now()
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(s.Interval):
		}
	}
}

func (s *Server) report(last *string, what string, err error) {
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if msg != *last {
		if msg != "" {
			log.Printf("%s: %s", what, msg)
		} else {
			log.Printf("%s: recovered", what)
		}
	}
	*last = msg
}

type badRequest string

func (e badRequest) Error() string { return string(e) }

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	get := func(path string, fn func(q params) (any, error), allowed ...string) {
		mux.HandleFunc("GET "+path, func(w http.ResponseWriter, r *http.Request) {
			v, err := func() (any, error) {
				q, err := parseParams(r.URL.RawQuery, allowed)
				if err != nil {
					return nil, err
				}
				return fn(q)
			}()
			if br, ok := err.(badRequest); ok {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": string(br)})
				return
			}
			if err != nil {
				log.Printf("%s: %v", path, err)
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
				return
			}
			writeJSON(w, http.StatusOK, v)
		})
	}
	totals := func(fn func(TotalsFilter) ([]Total, error)) func(params) (any, error) {
		return func(q params) (any, error) {
			return fn(TotalsFilter{From: q["from"], To: q["to"], Kind: q["kind"]})
		}
	}
	get("/api/v1/summary", totals(s.DB.Summary), "from", "to", "kind")
	get("/api/v1/matrix", totals(s.DB.Matrix), "from", "to", "kind")
	get("/api/v1/daily", totals(s.DB.Daily), "from", "to", "kind")
	get("/api/v1/usage", func(params) (any, error) { return s.DB.Usage(time.Now()) })
	get("/api/v1/usage/daily", func(q params) (any, error) { return s.DB.UsageDaily(q["from"], q["to"]) }, "from", "to")
	get("/api/v1/moves", s.moves, "outcome", "kind", "direction", "src", "dst", "tier", "run", "from", "to", "before", "limit")
	get("/api/v1/runs", s.runs, "before", "limit")
	get("/api/v1/status", func(params) (any, error) { return s.status() })
	for path, name := range map[string]string{"/{$}": "index.html", "/app.css": "app.css", "/app.js": "app.js", "/icon.svg": "icon.svg"} {
		mux.HandleFunc("GET "+path, func(w http.ResponseWriter, r *http.Request) { http.ServeFileFS(w, r, web, "web/"+name) })
	}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		st, err := s.status()
		if err != nil || !st.OK {
			http.Error(w, "unhealthy", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "ok")
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Cache-Control", "no-store")
		h.Set("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
		h.Set("Cross-Origin-Resource-Policy", "same-origin")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("X-Content-Type-Options", "nosniff")
		if r.URL.Path != "/healthz" && !s.hostAllowed(r.Host) {
			http.Error(w, "unknown host", http.StatusMisdirectedRequest)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

// hostAllowed stops a website from reading the page through a visitor's browser, by pointing a name of its
// own at this address (DNS rebinding).
func (s *Server) hostAllowed(host string) bool {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	return len(s.Hosts) == 0 || slices.ContainsFunc(s.Hosts, func(h string) bool { return strings.EqualFold(h, host) })
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		log.Printf("encode: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(b)
}

type params map[string]string

func parseParams(raw string, allowed []string) (params, error) {
	q, err := url.ParseQuery(raw)
	if err != nil {
		return nil, badRequest("malformed query")
	}
	out := params{}
	for _, k := range allowed {
		if v := q.Get(k); v != "" {
			out[k] = v
		}
		q.Del(k)
	}
	// A misspelt filter would otherwise silently return everything.
	for k := range q {
		return nil, badRequest(fmt.Sprintf("unknown parameter %q", k))
	}
	for _, k := range []string{"from", "to"} {
		if v, ok := out[k]; ok {
			if _, err := time.Parse(time.DateOnly, v); err != nil {
				return nil, badRequest(k + " must be a date (YYYY-MM-DD)")
			}
		}
	}
	return out, nil
}

func (q params) limit() (int, error) {
	v, ok := q["limit"]
	if !ok {
		return 100, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 || n > 500 {
		return 0, badRequest("limit must be between 1 and 500")
	}
	return n, nil
}

func (s *Server) moves(q params) (any, error) {
	limit, err := q.limit()
	if err != nil {
		return nil, err
	}
	f := MovesFilter{
		Outcome: q["outcome"], Kind: q["kind"], Direction: q["direction"], Src: q["src"], Dst: q["dst"], Tier: q["tier"],
		RunID: q["run"], From: q["from"], To: q["to"], Limit: limit + 1,
	}
	if v, ok := q["before"]; ok {
		if n, err := fmt.Sscanf(v, "%d-%d", &f.BeforeTS, &f.BeforeID); err != nil || n != 2 || f.BeforeID < 1 {
			return nil, badRequest("invalid before")
		}
	}
	ms, err := s.DB.Moves(f)
	if err != nil {
		return nil, err
	}
	out := struct {
		Moves []MoveRecord `json:"moves"`
		Next  string       `json:"next,omitempty"` // pass as before
	}{Moves: ms}
	if len(ms) > limit {
		out.Moves = ms[:limit]
		last := out.Moves[limit-1]
		out.Next = fmt.Sprintf("%d-%d", last.TS.UnixMilli(), last.ID)
	}
	return out, nil
}

func (s *Server) runs(q params) (any, error) {
	limit, err := q.limit()
	if err != nil {
		return nil, err
	}
	before := int64(math.MaxInt64)
	if v, ok := q["before"]; ok {
		if before, err = strconv.ParseInt(v, 10, 64); err != nil {
			return nil, badRequest("invalid before")
		}
	}
	rs, err := s.DB.Runs(before, limit+1)
	if err != nil {
		return nil, err
	}
	out := struct {
		Runs []RunRecord `json:"runs"`
		Next string      `json:"next,omitempty"`
	}{Runs: rs}
	if len(rs) > limit {
		out.Runs = rs[:limit]
		out.Next = strconv.FormatInt(out.Runs[limit-1].Started.UnixMilli(), 10)
	}
	return out, nil
}

type Status struct {
	OK            bool       `json:"ok"`
	LastScan      *time.Time `json:"last_scan"`
	IngestError   string     `json:"ingest_error,omitempty"`
	PruneError    string     `json:"prune_error,omitempty"`
	BadLines      int64      `json:"bad_lines"`
	RecordedSince *time.Time `json:"recorded_since"` // earlier moves are approximate
	Timezone      string     `json:"timezone"`
	Groups        []Group    `json:"groups"`
}

func (s *Server) status() (*Status, error) {
	bad, err := s.DB.metaInt("bad_lines")
	if err != nil {
		return nil, err
	}
	since, err := s.DB.metaInt("first_run_start")
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st := &Status{
		OK: s.scanErr == "" && !s.scanned.IsZero(), IngestError: s.scanErr, PruneError: s.pruneErr, BadLines: bad,
		Timezone: s.DB.loc.String(), Groups: s.Groups,
	}
	if !s.scanned.IsZero() {
		t := s.scanned.UTC()
		st.LastScan = &t
	}
	if since > 0 {
		t := time.UnixMilli(since).UTC()
		st.RecordedSince = &t
	}
	return st, nil
}
