package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/tiercheck"
	"golang.org/x/sys/unix"
)

// xattrTimeout bounds a read or write of MergerFS's control file. MergerFS answers it from the same thread pool that
// serves file access, so while every thread waits on a hung branch, the request waits too.
var xattrTimeout = 10 * time.Second

func runMergerFS(args []string) {
	sub := "fstab"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		sub = args[0]
		args = args[1:]
	}
	fs := flag.NewFlagSet("mergerfs", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
	interval := fs.Duration("interval", 15*time.Second, "watch: time between health checks")
	recoverAfter := fs.Int("recover-after", 3, "watch: consecutive good checks before a dropped tier is re-attached")
	_ = fs.Parse(args)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}
	for _, w := range cfg.Warnings() {
		log.Printf("WARNING: %s", w)
	}

	ctrl := newBranchControl(cfg.MergedMount)
	switch sub {
	case "fstab":
		fmt.Println(cfg.MergerFSFstabLine())
	case "sync":
		spec, skipped, err := cfg.ActiveMergerFSBranchSpec(tiercheck.Verify)
		if err != nil {
			log.Fatalf("mergerfs sync aborted: %v", err)
		}
		if len(skipped) > 0 {
			log.Printf("WARNING: omitting unavailable optional tier(s) from MergerFS branches: [%s]", strings.Join(skipped, ", "))
		}
		if err := ctrl.apply(spec); err != nil {
			log.Fatalf("failed to live-update %s (is MergerFS mounted at %s and running as root?): %v", ctrl.path, cfg.MergedMount, err)
		}
		log.Printf("live-updated MergerFS branches on %s: %s (func.getattr=ff, cache.statfs=60)", cfg.MergedMount, spec)
	case "watch":
		if *interval < time.Second || *recoverAfter < 1 {
			log.Fatalf("watch needs --interval >= 1s and --recover-after >= 1")
		}
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		w := newBranchWatcher(cfg, ctrl, *recoverAfter)
		log.Printf("watching %d tier(s) of %s every %s (re-attach after %d good checks)",
			len(cfg.Tiers), cfg.MergedMount, *interval, *recoverAfter)
		w.tick()
		t := time.NewTicker(*interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				w.tick()
			}
		}
	default:
		log.Fatalf("unknown mergerfs subcommand %q (expected 'fstab', 'sync' or 'watch')", sub)
	}
}

// branchControl reads and writes MergerFS's runtime settings through its control file, with a timeout. A call that
// times out is left running (it cannot be cancelled), and no new call is made until it returns.
type branchControl struct {
	path string

	mu   sync.Mutex
	busy bool

	// For tests.
	get func(path string) (string, error)
	set func(path, name, value string) error
}

var errControlBusy = errors.New("an earlier request to the MergerFS control file has not returned yet")

func newBranchControl(mergedMount string) *branchControl {
	return &branchControl{path: mergedMount + "/.mergerfs", get: getBranchesXattr, set: setXattr}
}

func getBranchesXattr(path string) (string, error) {
	buf := make([]byte, 64*1024)
	n, err := unix.Getxattr(path, "user.mergerfs.branches", buf)
	if err != nil {
		return "", err
	}
	return string(buf[:n]), nil
}

func setXattr(path, name, value string) error {
	return unix.Setxattr(path, name, []byte(value), 0)
}

func (c *branchControl) do(fn func()) error {
	c.mu.Lock()
	if c.busy {
		c.mu.Unlock()
		return errControlBusy
	}
	c.busy = true
	c.mu.Unlock()
	done := make(chan struct{})
	go func() {
		fn()
		c.mu.Lock()
		c.busy = false
		c.mu.Unlock()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-time.After(xattrTimeout):
		return fmt.Errorf("%s did not answer within %s", c.path, xattrTimeout)
	}
}

func (c *branchControl) branches() (string, error) {
	var v string
	var err error
	if derr := c.do(func() { v, err = c.get(c.path) }); derr != nil {
		return "", derr
	}
	return v, err
}

// apply sets the branches, plus first-found getattr and cached statfs so that stat calls on local files do not fan
// out to slow tiers.
func (c *branchControl) apply(spec string) error {
	var err error
	if derr := c.do(func() {
		if err = c.set(c.path, "user.mergerfs.branches", spec); err != nil {
			return
		}
		_ = c.set(c.path, "user.mergerfs.func.getattr", "ff")
		_ = c.set(c.path, "user.mergerfs.cache.statfs", "60")
	}); derr != nil {
		return derr
	}
	return err
}

// normalizeBranches reduces a branch list to "path=MODE" entries, dropping per-branch options such as a minimum free
// space ("/mnt/a=RW,100G"), so that what MergerFS reports compares equal to what was set.
func normalizeBranches(spec string) string {
	var out []string
	for _, b := range strings.Split(strings.TrimSpace(spec), ":") {
		if b == "" {
			continue
		}
		path, mode, _ := strings.Cut(b, "=")
		mode, _, _ = strings.Cut(mode, ",")
		if mode == "" {
			mode = "RW"
		}
		out = append(out, path+"="+strings.ToUpper(mode))
	}
	return strings.Join(out, ":")
}

// branchWatcher keeps MergerFS's branches in step with tier health. An attached tier that fails a check is dropped at
// once. A tier that stopped answering is re-attached after recoverAfter good checks in a row, so a flapping server is
// not re-added on every brief recovery. A tier that was only unmounted is attached on its first good check.
type branchWatcher struct {
	cfg          *config.Config
	ctrl         *branchControl
	recoverAfter int
	check        func(config.TierConfig) error

	dropped  map[string]int // tier ID -> good checks since it was dropped
	inFlight map[string]bool
	mu       sync.Mutex
}

// checkGrace is how much longer than a tier's probe timeout the watcher waits for its check. A check of a local tier
// is a plain stat, which can also hang (a dead iSCSI session or FUSE daemon); it then counts as failed and is not
// started again until it returns.
var checkGrace = 5 * time.Second

func newBranchWatcher(cfg *config.Config, ctrl *branchControl, recoverAfter int) *branchWatcher {
	return &branchWatcher{
		cfg: cfg, ctrl: ctrl, recoverAfter: recoverAfter, dropped: map[string]int{}, inFlight: map[string]bool{},
		check: func(t config.TierConfig) error {
			tiercheck.Forget(t) // always probe afresh
			return tiercheck.Verify(t)
		},
	}
}

func (w *branchWatcher) tick() {
	errs := w.checkAll()

	for i, t := range w.cfg.Tiers {
		good, wasDropped := w.dropped[t.ID]
		switch {
		case errs[i] != nil:
			if !wasDropped && t.IsOptional() {
				log.Printf("dropping tier %s from %s: %v", t.ID, w.cfg.MergedMount, errs[i])
			}
			w.dropped[t.ID] = 0
			if errors.Is(errs[i], btrfs.ErrNotMountPoint) {
				// Not mounted is a clean state, not a sick server: attach as soon as it is mounted and answers.
				w.dropped[t.ID] = w.recoverAfter - 1
			}
		case wasDropped && good+1 >= w.recoverAfter:
			log.Printf("tier %s answered %d checks in a row: re-attaching it", t.ID, good+1)
			delete(w.dropped, t.ID)
		case wasDropped:
			w.dropped[t.ID] = good + 1
		}
	}

	spec, skipped, err := w.cfg.ActiveMergerFSBranchSpec(func(t config.TierConfig) error {
		if _, ok := w.dropped[t.ID]; ok {
			return errors.New("unavailable")
		}
		return nil
	})
	if err != nil {
		log.Printf("leaving MergerFS branches unchanged: %v", err)
		return
	}
	cur, err := w.ctrl.branches()
	if err != nil {
		log.Printf("cannot read MergerFS branches: %v", err)
		return
	}
	if normalizeBranches(cur) == normalizeBranches(spec) {
		return
	}
	if err := w.ctrl.apply(spec); err != nil {
		log.Printf("cannot update MergerFS branches: %v", err)
		return
	}
	note := ""
	if len(skipped) > 0 {
		note = fmt.Sprintf(" (without [%s])", strings.Join(skipped, ", "))
	}
	log.Printf("live-updated MergerFS branches on %s: %s%s", w.cfg.MergedMount, spec, note)
}

// checkAll checks every tier in parallel and returns one result per tier. A check that has not returned by its
// deadline counts as failed.
func (w *branchWatcher) checkAll() []error {
	type result struct {
		i   int
		err error
	}
	results := make(chan result, len(w.cfg.Tiers))
	errs := make([]error, len(w.cfg.Tiers))
	waiting := map[int]bool{}
	wait := time.Duration(0)
	for i, t := range w.cfg.Tiers {
		w.mu.Lock()
		busy := w.inFlight[t.ID]
		w.inFlight[t.ID] = true
		w.mu.Unlock()
		if busy {
			errs[i] = errors.New("previous check has not returned")
			continue
		}
		wait = max(wait, t.ProbeTimeoutParsed()+checkGrace)
		waiting[i] = true
		go func() {
			err := w.check(t)
			w.mu.Lock()
			delete(w.inFlight, t.ID)
			w.mu.Unlock()
			results <- result{i, err}
		}()
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	for len(waiting) > 0 {
		select {
		case r := <-results:
			errs[r.i] = r.err
			delete(waiting, r.i)
		case <-timer.C:
			for i := range waiting {
				errs[i] = errors.New("check did not return in time")
			}
			return errs
		}
	}
	return errs
}
