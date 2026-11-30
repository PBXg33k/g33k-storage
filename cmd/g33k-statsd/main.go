// Command g33k-statsd serves statistics from the events recorded by g33k-storage. It only reads them, and
// needs no privileges beyond that.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
	_ "time/tzdata"

	"github.com/PBXg33k/g33k-storage/internal/stats"
	"github.com/dustin/go-humanize"
)

const usage = `usage: g33k-statsd <command> [flags]

  serve     ingest events and serve the API
  backfill  add moves made before events were recorded, from a state DB snapshot
  backup    write a checked copy of the database
  health    check a running daemon`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "serve":
		err = serve(os.Args[2:])
	case "backfill":
		err = backfill(os.Args[2:])
	case "backup":
		err = backup(os.Args[2:])
	case "health":
		err = health(os.Args[2:])
	default:
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	if err != nil {
		log.Fatal(err)
	}
}

type common struct {
	db, zone *string
	keepDays *int
}

func commonFlags(fs *flag.FlagSet) common {
	return common{
		db:       fs.String("db", "", "Statistics database (its directory must exist)"),
		zone:     fs.String("timezone", "UTC", "Time zone of daily totals; fixed once the database exists"),
		keepDays: fs.Int("keep-moves-days", 365, "Days to keep individual moves and runs (daily totals are kept forever)"),
	}
}

func (c common) open() (*stats.DB, error) {
	if *c.db == "" {
		return nil, errors.New("--db is required")
	}
	if *c.keepDays < 1 {
		return nil, errors.New("--keep-moves-days must be at least 1")
	}
	loc, err := time.LoadLocation(*c.zone)
	if err != nil {
		return nil, err
	}
	return stats.Open(*c.db, loc)
}

func days(n int) time.Duration { return time.Duration(n) * 24 * time.Hour }

func serve(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	c := commonFlags(fs)
	dir := fs.String("events", "", "Events directory")
	listen := fs.String("listen", "127.0.0.1:8099", "Address to listen on. There is no access control: use an authenticating proxy")
	interval := fs.Duration("interval", 2*time.Second, "Time between reads of the event files")
	usageDays := fs.Int("keep-usage-days", 90, "Days to keep each usage sample (the last of each day is kept forever)")
	var groups groupFlag
	fs.Var(&groups, "shared", "Tiers that share one capacity, as name=tier,tier: the page shows them together, without percentages (repeatable)")
	hosts := fs.String("hosts", "", "Comma-separated host names to answer to (default: any). Set this if it can be reached without signing in")
	_ = fs.Parse(args)
	if *dir == "" {
		return errors.New("--events is required")
	}
	if *interval < 100*time.Millisecond || *usageDays < 1 {
		return errors.New("--interval must be at least 100ms and --keep-usage-days at least 1")
	}
	db, err := c.open()
	if err != nil {
		return err
	}
	defer db.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	s := &stats.Server{DB: db, Dir: *dir, Interval: *interval, Groups: groups, Retention: stats.Retention{Moves: days(*c.keepDays), Usage: days(*usageDays)}}
	if *hosts != "" {
		s.Hosts = strings.Split(*hosts, ",")
	}
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	srv := &http.Server{
		Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 60 * time.Second, IdleTimeout: 2 * time.Minute, MaxHeaderBytes: 64 << 10,
	}
	ingested := make(chan struct{})
	go func() { defer close(ingested); s.Ingest(ctx) }()
	failed := make(chan error, 1)
	go func() { failed <- srv.Serve(ln) }()
	log.Printf("listening on %s", ln.Addr())
	select {
	case err = <-failed:
		stop()
	case <-ctx.Done():
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}
	<-ingested // before the database is closed
	return err
}

type groupFlag []stats.Group

func (g *groupFlag) String() string { return "" }

func (g *groupFlag) Set(s string) error {
	name, tiers, ok := strings.Cut(s, "=")
	if !ok || name == "" || tiers == "" {
		return errors.New("want name=tier,tier")
	}
	*g = append(*g, stats.Group{Name: name, Tiers: strings.Split(tiers, ",")})
	return nil
}

type rankFlag map[string]int

func (r rankFlag) String() string { return "" }

func (r rankFlag) Set(s string) error {
	id, v, ok := strings.Cut(s, "=")
	n, err := strconv.Atoi(v)
	if !ok || id == "" || err != nil || n < 0 {
		return errors.New("want tier=rank")
	}
	r[id] = n
	return nil
}

func backfill(args []string) error {
	fs := flag.NewFlagSet("backfill", flag.ExitOnError)
	c := commonFlags(fs)
	snap := fs.String("snapshot", "", "State DB snapshot (.db or .db.gz), never the live DB")
	ranks := rankFlag{}
	fs.Var(ranks, "rank", "Rank of a tier that is no longer configured, as tier=rank (repeatable)")
	replace := fs.Bool("replace", false, "Replace an earlier backfill")
	dryRun := fs.Bool("dry-run", false, "Only report what would be added")
	_ = fs.Parse(args)
	if *snap == "" {
		return errors.New("--snapshot is required")
	}
	db, err := c.open()
	if err != nil {
		return err
	}
	defer db.Close()
	res, err := db.Backfill(stats.BackfillOptions{
		Snapshot: *snap, Ranks: ranks, Replace: *replace, DryRun: *dryRun, Keep: days(*c.keepDays), Now: time.Now(),
	})
	if err != nil {
		return err
	}
	log.Printf("%d rows before %s are %d moves, %s", res.Rows, res.Before.Format(time.DateTime), res.Moves, humanize.IBytes(uint64(res.Bytes)))
	for id, n := range res.UnknownTiers {
		log.Printf("WARNING: rank of tier %s is unknown, so the direction of %d moves is too: pass --rank %s=N", id, n, id)
	}
	if *dryRun {
		log.Print("dry run: nothing was changed")
	}
	return nil
}

func backup(args []string) error {
	fs := flag.NewFlagSet("backup", flag.ExitOnError)
	c := commonFlags(fs)
	to := fs.String("to", "", "Directory for the copies; must exist")
	keep := fs.Int("keep", 14, "Copies to keep, besides those of the first of each month")
	_ = fs.Parse(args)
	if *to == "" {
		return errors.New("--to is required")
	}
	if _, err := os.Stat(*c.db); err != nil { // never back up a new, empty database
		return err
	}
	db, err := c.open()
	if err != nil {
		return err
	}
	defer db.Close()
	path, err := db.Backup(*to, *keep, time.Now())
	if err != nil {
		return err
	}
	log.Printf("wrote %s", path)
	return nil
}

func health(args []string) error {
	fs := flag.NewFlagSet("health", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:8099", "Address of the daemon")
	_ = fs.Parse(args)
	c := &http.Client{Timeout: 5 * time.Second}
	res, err := c.Get("http://" + *addr + "/healthz")
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return errors.New(res.Status)
	}
	return nil
}
