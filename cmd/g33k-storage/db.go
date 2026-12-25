package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/store"
)

// openStore opens the state DB. With database_mount set it refuses to create a missing DB, so an
// unmounted tmpfs or a start before restore can never begin with an empty one.
func openStore(cfg *config.Config) (*store.Store, error) {
	if cfg.DatabaseMount != "" {
		if err := btrfs.VerifyMountPoint(cfg.DatabaseMount); err != nil {
			return nil, fmt.Errorf("database_mount: %w", err)
		}
		if _, err := os.Stat(cfg.DatabasePath); err != nil {
			return nil, fmt.Errorf("state DB not restored yet (run 'g33k-storage db restore'): %w", err)
		}
	}
	return store.Open(cfg.DatabasePath)
}

func runDB(args []string) {
	if len(args) < 1 {
		log.Fatalf("usage: g33k-storage db <restore|snapshot|check|init> [flags]")
	}
	sub := args[0]
	fs := flag.NewFlagSet("db "+sub, flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath, "Path to config.yaml")
	from := fs.String("from", "", "snapshot: publish this DB file instead of the live one")
	force := fs.Bool("force", false, "snapshot: bypass the row-count collapse guard")
	path := fs.String("path", "", "check/init: operate on this DB file instead of database_path")
	_ = fs.Parse(args[1:])

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}
	if *path != "" {
		if sub != "check" && sub != "init" {
			log.Fatalf("--path only applies to check and init")
		}
		cfg.DatabasePath = *path
		cfg.DatabaseMount = ""
	}
	if sub == "check" {
		c, err := store.IntegrityCheck(cfg.DatabasePath)
		if err != nil {
			log.Fatalf("state DB %s: %v", cfg.DatabasePath, err)
		}
		fmt.Printf("OK: %s (%+v)\n", cfg.DatabasePath, c)
		return
	}
	if sub != "init" && cfg.DatabaseSnapshot.Dir == "" {
		log.Fatalf("database_snapshot.dir is not configured")
	}
	if *from == "" && cfg.DatabaseMount != "" {
		if err := btrfs.VerifyMountPoint(cfg.DatabaseMount); err != nil {
			log.Fatalf("database_mount: %v", err)
		}
	}

	switch sub {
	case "restore":
		unlock, err := lockSnapshots(cfg)
		if err != nil {
			log.Fatalf("snapshot lock: %v", err)
		}
		defer unlock()
		src, err := store.Restore(cfg.DatabasePath, cfg.DatabaseSnapshot.Dir)
		if err != nil {
			log.Fatalf("restore: %v (start empty only on purpose: 'g33k-storage db init')", err)
		}
		if src == "" {
			log.Printf("[db] %s already present, nothing restored", cfg.DatabasePath)
			return
		}
		log.Printf("[db] restored %s from %s", cfg.DatabasePath, src)
	case "snapshot":
		src := cfg.DatabasePath
		if *from != "" {
			src = *from
		}
		unlock, err := lockSnapshots(cfg)
		if err != nil {
			log.Fatalf("snapshot lock: %v", err)
		}
		defer unlock()
		// A stop timeout sends SIGTERM: end early and remove the staging copy instead of leaving a DB-sized
		// file on the tmpfs. SIGKILL cannot be caught; the next snapshot removes what that leaves.
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		path, published, err := store.Snapshot(src, store.SnapshotOptions{
			Dir:        cfg.DatabaseSnapshot.Dir,
			KeepHourly: cfg.DatabaseSnapshot.KeepHourly,
			KeepDaily:  cfg.DatabaseSnapshot.KeepDaily,
			Force:      *force,
			Ctx:        ctx,
		})
		if err != nil {
			unlock()
			if ctx.Err() != nil {
				log.Fatalf("snapshot interrupted by a signal; staging copy removed, nothing published")
			}
			log.Fatalf("snapshot: %v", err)
		}
		if !published {
			log.Printf("[db] unchanged since last snapshot")
			return
		}
		log.Printf("[db] published %s", path)
	case "init":
		if _, err := os.Stat(cfg.DatabasePath); err == nil || !errors.Is(err, os.ErrNotExist) {
			log.Fatalf("%s already exists (or cannot be checked); refusing to init", cfg.DatabasePath)
		}
		st, err := store.Open(cfg.DatabasePath)
		if err != nil {
			log.Fatalf("init: %v", err)
		}
		_ = st.Close()
		log.Printf("[db] created empty %s", cfg.DatabasePath)
	default:
		log.Fatalf("unknown db subcommand %q", sub)
	}
}

// lockSnapshots serializes the hourly timer, the post-mover hook and the shutdown snapshot.
func lockSnapshots(cfg *config.Config) (func(), error) {
	p := filepath.Join(filepath.Dir(cfg.LockPath), "db-snapshot.lock")
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(p, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX); err != nil {
		_ = f.Close()
		return nil, err
	}
	return func() { _ = f.Close() }, nil
}
