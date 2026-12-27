package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/dustin/go-humanize"
	"gopkg.in/yaml.v3"
)

type Config struct {
	MergedMount  string `yaml:"merged_mount"`
	DatabasePath string `yaml:"database_path"`
	// DatabaseMount, when set, must be a mounted filesystem containing DatabasePath, and the DB must
	// already exist there. Prevents silently creating an empty DB before a tmpfs-backed one is restored.
	DatabaseMount    string                 `yaml:"database_mount,omitempty"`
	DatabaseSnapshot DatabaseSnapshotConfig `yaml:"database_snapshot,omitempty"`
	LockPath         string                 `yaml:"lock_path"`
	// TargetHoldsPath is the file 'g33k-storage hold' writes: tiers that plan/run must not move files into
	// until the hold expires or is released.
	TargetHoldsPath string             `yaml:"target_holds_path,omitempty"`
	Events          EventsConfig       `yaml:"events,omitempty"`
	MergerFS        MergerFSConfig     `yaml:"mergerfs"`
	CriticalSync    CriticalSyncConfig `yaml:"critical_sync"`
	Tiers           []TierConfig       `yaml:"tiers"`
	Rules           []PathRule         `yaml:"rules"`
	Heat            HeatConfig         `yaml:"heat"`
	Mover           MoverConfig        `yaml:"mover"`
}

// EventsConfig enables recording moves, runs and tier usage as NDJSON files (package events).
type EventsConfig struct {
	Dir           string `yaml:"dir"` // must already exist; empty disables events
	RetentionDays int    `yaml:"retention_days"`
}

type DatabaseSnapshotConfig struct {
	Dir        string `yaml:"dir"`
	KeepHourly int    `yaml:"keep_hourly"`
	KeepDaily  int    `yaml:"keep_daily"`
}

type CriticalSyncConfig struct {
	Enabled        bool     `yaml:"enabled"`
	ReplicaDirName string   `yaml:"replica_dir_name"`
	Sources        []string `yaml:"sources"`
}

type MergerFSConfig struct {
	PassthroughIO string `yaml:"passthrough_io"`
	CreatePolicy  string `yaml:"create_policy"`
	MinFreeSpace  string `yaml:"min_free_space"`
	MoveOnENOSPC  string `yaml:"move_on_enospc"`
	CacheFiles    string `yaml:"cache_files"`
}

type PrestageMapping struct {
	SourceSubdir string `yaml:"source_subdir"`
	TargetPrefix string `yaml:"target_prefix,omitempty"`
}

type TierConfig struct {
	ID                string  `yaml:"id"`
	Rank              int     `yaml:"rank"`
	MountPoint        string  `yaml:"mount_point"`
	StorageRoot       string  `yaml:"storage_root"`
	FSType            string  `yaml:"fs_type"`
	ReadOnly          bool    `yaml:"read_only"`
	Optional          *bool   `yaml:"optional,omitempty"`
	RequireMountPoint *bool   `yaml:"require_mount_point,omitempty"`
	MergerFSMode      string  `yaml:"mergerfs_mode,omitempty"`
	HighWatermarkPct  float64 `yaml:"high_watermark_pct"`
	LowWatermarkPct   float64 `yaml:"low_watermark_pct"`
	// PromoteCeilingPct caps how full moves into this tier from a slower tier (promotions, recalls, upward policy
	// moves) may make it. Defaults to LowWatermarkPct, so the gap up to HighWatermarkPct stays free for new writes;
	// set it to HighWatermarkPct to let promotions fill the tier up to the high watermark.
	PromoteCeilingPct float64           `yaml:"promote_ceiling_pct,omitempty"`
	MinFreeBytes      string            `yaml:"min_free_bytes"`
	MinFileSize       string            `yaml:"min_file_size,omitempty"`
	RecallSmallFiles  bool              `yaml:"recall_small_files,omitempty"`
	BeesUnit          string            `yaml:"bees_unit,omitempty"`
	MinUnallocatedPct float64           `yaml:"min_unallocated_pct,omitempty"`
	PrestageMappings  []PrestageMapping `yaml:"prestage_mappings,omitempty"`
	// ProbeTimeout limits how long a network tier may take to answer a responsiveness probe (default 10s).
	ProbeTimeout string `yaml:"probe_timeout,omitempty"`
	// IOGroup names a shared physical I/O domain (NIC, USB hub, or cloud backend) for mover concurrency locking.
	// Defaults to the tier's ID when omitted.
	IOGroup string `yaml:"io_group,omitempty"`
	// MaxConcurrentReads caps how many parallel moves may read from this tier's io_group simultaneously toward
	// distinct destinations while no move is writing into it. 0 (default) or 1 allows at most 1 reader.
	MaxConcurrentReads int `yaml:"max_concurrent_reads,omitempty"`
	// MaxConcurrentWrites caps how many parallel moves may write into this tier's io_group at once (each from a
	// different io_group). 0 (default) or 1 keeps destination writes exclusive. Raise it for a destination whose
	// per-file latency (network round trips, fsync on the server) rather than bandwidth limits the mover, such
	// as an NFS tier.
	MaxConcurrentWrites int `yaml:"max_concurrent_writes,omitempty"`
	// FullDuplex lets this tier's io_group serve reads and writes at the same time (up to max_concurrent_reads
	// readers and max_concurrent_writes writers), for a backend whose reads and writes don't compete, such as S3
	// over a symmetric WAN link. Off (default), a group has readers or writers, never both, which suits disks
	// where mixed traffic means seeking. It applies only if every tier in the io_group sets it.
	FullDuplex bool `yaml:"full_duplex,omitempty"`
	// WalkConcurrency is how many directories the planner reads at once while scanning this tier. 0 (default)
	// picks DefaultWalkConcurrency for the tier's fs_type. A walk over NFS or JuiceFS waits on a round trip per
	// directory, so reading several directories in parallel shortens it nearly in proportion.
	WalkConcurrency int `yaml:"walk_concurrency,omitempty"`
	// MinUnallocatedBytes, when set, replaces min_unallocated_pct with an absolute floor (e.g. "100GiB"). It also
	// requires enough devices with room for a new metadata chunk (as many as the metadata profile has copies, e.g. 3
	// for RAID1C3), which a total alone misses when all unallocated space sits on one or two devices.
	MinUnallocatedBytes string `yaml:"min_unallocated_bytes,omitempty"`

	MinUnallocatedBytesParsed uint64 `yaml:"-"`

	MinFreeBytesParsed uint64        `yaml:"-"`
	MinFileSizeParsed  int64         `yaml:"-"`
	probeTimeoutParsed time.Duration `yaml:"-"`
}

// DefaultProbeTimeout is how long a network tier may take to answer a probe unless probe_timeout says otherwise.
const DefaultProbeTimeout = 10 * time.Second

// IsNetwork reports whether the tier is a network file system that can hang instead of failing (NFS hard mounts).
// Such tiers are probed in a child process before use (package tiercheck).
func (t TierConfig) IsNetwork() bool {
	return t.FSType == "nfs" || t.FSType == "nfs4"
}

// ProbeTimeoutParsed returns the tier's probe timeout.
func (t TierConfig) ProbeTimeoutParsed() time.Duration {
	if t.probeTimeoutParsed > 0 {
		return t.probeTimeoutParsed
	}
	return DefaultProbeTimeout
}

// EffectiveIOGroup returns the concurrency lock key for this tier (IOGroup if set, otherwise ID).
func (t TierConfig) EffectiveIOGroup() string {
	if g := strings.TrimSpace(t.IOGroup); g != "" {
		return g
	}
	return t.ID
}

// EffectiveMaxConcurrentWrites returns the parallel write limit for this tier (at least 1).
func (t TierConfig) EffectiveMaxConcurrentWrites() int {
	if t.MaxConcurrentWrites > 1 {
		return t.MaxConcurrentWrites
	}
	return 1
}

// MaxWalkConcurrency bounds walk_concurrency.
const MaxWalkConcurrency = 256

// DefaultWalkConcurrency returns the walk_concurrency used when a tier leaves it unset: 16 for NFS, 8 for JuiceFS
// (both latency-bound, one round trip per directory) and 1 (a plain sequential walk) for local file systems.
func DefaultWalkConcurrency(fsType string) int {
	switch fsType {
	case "nfs", "nfs4":
		return 16
	case "juicefs":
		return 8
	}
	return 1
}

// EffectiveWalkConcurrency returns how many directories the planner reads at once on this tier (at least 1).
func (t TierConfig) EffectiveWalkConcurrency() int {
	if t.WalkConcurrency > 0 {
		return t.WalkConcurrency
	}
	return DefaultWalkConcurrency(t.FSType)
}

// EffectiveMaxConcurrentReads returns the read fan-out limit for this tier (at least 1).
func (t TierConfig) EffectiveMaxConcurrentReads() int {
	if t.MaxConcurrentReads > 1 {
		return t.MaxConcurrentReads
	}
	return 1
}

// AcceptsFileSize reports whether a file of this size meets the tier's min_file_size (a file exactly at the
// minimum is accepted). It only governs choosing a tier as a move destination: it is deliberately not part of
// AllowedRankRange, so small files already on the tier stay unless recall_small_files is set.
func (t TierConfig) AcceptsFileSize(size int64) bool {
	return size >= t.MinFileSizeParsed
}

// RequiresMountPoint reports whether this tier must be an active kernel mountpoint
// (st_dev != parent st_dev). Defaults to true for /mnt/* and /media/* paths unless
// explicitly overridden via require_mount_point: false (e.g. in local temp-dir tests).
func (t TierConfig) RequiresMountPoint() bool {
	if t.RequireMountPoint != nil {
		return *t.RequireMountPoint
	}
	return strings.HasPrefix(t.MountPoint, "/mnt/") || strings.HasPrefix(t.MountPoint, "/media/")
}

// IsOptional reports whether the unified pool may boot/sync without this tier mounted
// (e.g. removable USB pools, iSCSI NAS pools, or WAN JuiceFS mounts).
func (t TierConfig) IsOptional() bool {
	if t.Optional != nil {
		return *t.Optional
	}
	return t.FSType == "juicefs" || t.IsNetwork() || t.ReadOnly
}

type PathRule struct {
	Name         string   `yaml:"name"`
	PathPrefixes []string `yaml:"path_prefixes,omitempty"`
	Extensions   []string `yaml:"extensions,omitempty"`
	MaxSizeBytes string   `yaml:"max_size_bytes,omitempty"`
	MinTierRank  int      `yaml:"min_tier_rank"`
	MaxTierRank  int      `yaml:"max_tier_rank"`

	MaxSizeBytesParsed int64 `yaml:"-"`
}

type HeatConfig struct {
	HalfLifeHours           float64  `yaml:"half_life_hours"`
	FlushIntervalSec        int      `yaml:"flush_interval_sec"`
	PromoteScoreThreshold   float64  `yaml:"promote_score_threshold"`
	HotScoreThreshold       float64  `yaml:"hot_score_threshold"`
	PromoteTargetRank       int      `yaml:"promote_target_rank"`
	PrestageSeasonThreshold float64  `yaml:"prestage_season_threshold"`
	PrestageLookaheadCount  int      `yaml:"prestage_lookahead_count"`
	PrestageCrossSeason     bool     `yaml:"prestage_cross_season"`
	IgnoreComms             []string `yaml:"ignore_comms"`
	IgnoreCgroupSubstrings  []string `yaml:"ignore_cgroup_substrings"`
}

// mover.idle_source values.
const (
	IdleSourceAtime = "atime"
	IdleSourceHeat  = "heat"
)

type MoverConfig struct {
	MinFileAgeMinutes   int             `yaml:"min_file_age_minutes"`
	MinDemoteIdleDays   map[int]float64 `yaml:"min_demote_idle_days"`
	MaxBytesPerRun      string          `yaml:"max_bytes_per_run"`
	VerifyBlake3        bool            `yaml:"verify_blake3"`
	VerifyBlake3Remote  bool            `yaml:"verify_blake3_remote,omitempty"`
	PauseBeesDuringMove bool            `yaml:"pause_bees_during_move"`
	SkipExtensions      []string        `yaml:"skip_extensions"`
	// VerifyBlake3NFS reads every file back from an NFS destination to check its BLAKE3 digest (default true).
	// When false, the mover still hashes the source while copying and relies on fsync (NFS COMMIT) and a size
	// check: the read-back mostly comes from the server's page cache, so it checks the transfer, not the disks,
	// and doubles the traffic to the server.
	VerifyBlake3NFS *bool `yaml:"verify_blake3_nfs,omitempty"`
	// MaxRecallFilesPerRun caps recall_small_files moves per run across all tiers.
	MaxRecallFilesPerRun int `yaml:"max_recall_files_per_run,omitempty"`
	// MaxConcurrentMoves caps how many moves may execute in parallel across io_groups.
	// 0 (default) sizes concurrency automatically from configured io_groups and max_concurrent_reads; 1 forces sequential moves.
	MaxConcurrentMoves int `yaml:"max_concurrent_moves,omitempty"`
	// ProactiveDrain also demotes cold files from tiers between their low and high watermark, down to the low
	// watermark, but only into tiers that stay at or below their own low watermark. It has the lowest priority
	// in max_bytes_per_run.
	ProactiveDrain bool `yaml:"proactive_drain,omitempty"`
	// MaxRunDuration caps how long a run moves files, counted from the end of planning (e.g. "4h"). Once it is
	// reached the run starts no more moves, finishes the ones in progress and ends with status time_limit, so the
	// next run plans again with fresh usage, heat and deletions. Empty or "0" means no limit.
	MaxRunDuration string `yaml:"max_run_duration,omitempty"`
	// IdleSource is what a file's idle age (min_demote_idle_days) counts from:
	//   - "atime" (default): the later of atime and mtime. Any read moves atime (on relatime mounts at most once a
	//     day), including scanners, hashing and sorting jobs, so one bulk read keeps a whole tier from demoting.
	//   - "heat": the later of mtime and the last read heatd recorded for any of the file's names. heatd leaves out
	//     heat.ignore_comms and heat.ignore_cgroup_substrings, so only real reads count. Reads made while heatd was
	//     not running are not seen.
	IdleSource string `yaml:"idle_source,omitempty"`
	// ProgressInterval is how often a run logs its planning progress and records it as a plan_progress event
	// (default 60s; "0" turns both off). SIGUSR2 logs it at any time.
	ProgressInterval string `yaml:"progress_interval,omitempty"`

	MaxBytesPerRunParsed uint64        `yaml:"-"`
	MaxRunDurationParsed time.Duration `yaml:"-"`
	// ProgressIntervalParsed is 0 when progress reports are off.
	ProgressIntervalParsed time.Duration `yaml:"-"`
}

func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	cfg, err := Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	return cfg, nil
}

func Parse(raw []byte) (*Config, error) {
	var cfg Config
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("empty configuration")
		}
		return nil, fmt.Errorf("parse yaml: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("parse trailing yaml document: %w", err)
	} else if err == nil {
		return nil, fmt.Errorf("multiple YAML documents are not supported")
	}
	if err := cfg.NormalizeAndValidate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func isWithin(path, dir string) bool {
	return path == dir || strings.HasPrefix(path, strings.TrimSuffix(dir, "/")+"/")
}

func (c *Config) NormalizeAndValidate() error {
	if c.MergedMount == "" {
		c.MergedMount = "/mnt/storage"
	}
	if c.DatabasePath == "" {
		c.DatabasePath = "/var/lib/g33k-storage/state.db"
	}
	c.DatabasePath = filepath.Clean(c.DatabasePath)
	if c.DatabaseMount != "" {
		c.DatabaseMount = filepath.Clean(c.DatabaseMount)
		if !strings.HasPrefix(c.DatabasePath, c.DatabaseMount+string(filepath.Separator)) {
			return fmt.Errorf("database_path %s must be inside database_mount %s", c.DatabasePath, c.DatabaseMount)
		}
		if !filepath.IsAbs(c.DatabaseSnapshot.Dir) {
			return fmt.Errorf("database_mount requires an absolute database_snapshot.dir")
		}
	}
	if c.DatabaseSnapshot.Dir != "" {
		c.DatabaseSnapshot.Dir = filepath.Clean(c.DatabaseSnapshot.Dir)
		if c.DatabaseMount != "" && strings.HasPrefix(c.DatabaseSnapshot.Dir+string(filepath.Separator), c.DatabaseMount+string(filepath.Separator)) {
			return fmt.Errorf("database_snapshot.dir must not be inside database_mount")
		}
		if c.DatabaseSnapshot.KeepHourly <= 0 {
			c.DatabaseSnapshot.KeepHourly = 24
		}
		if c.DatabaseSnapshot.KeepDaily <= 0 {
			c.DatabaseSnapshot.KeepDaily = 7
		}
	}
	if c.LockPath == "" {
		c.LockPath = "/run/g33k-storage/mover.lock"
	}
	if c.TargetHoldsPath == "" {
		c.TargetHoldsPath = "/var/lib/g33k-storage/target-holds.json"
	}
	c.TargetHoldsPath = filepath.Clean(c.TargetHoldsPath)
	if c.Events.RetentionDays < 0 {
		return fmt.Errorf("invalid events.retention_days %d (must be >= 0)", c.Events.RetentionDays)
	}
	if c.Events.RetentionDays == 0 {
		c.Events.RetentionDays = 90
	}
	if c.Events.Dir != "" {
		if !filepath.IsAbs(c.Events.Dir) {
			return fmt.Errorf("events.dir %q must be absolute", c.Events.Dir)
		}
		c.Events.Dir = filepath.Clean(c.Events.Dir)
		if isWithin(c.Events.Dir, filepath.Clean(c.MergedMount)) {
			return fmt.Errorf("events.dir %s must not be inside merged_mount", c.Events.Dir)
		}
	}
	if c.MergerFS.PassthroughIO == "" {
		c.MergerFS.PassthroughIO = "rw"
	}
	if c.MergerFS.CreatePolicy == "" {
		c.MergerFS.CreatePolicy = "ff"
	}
	if c.MergerFS.MinFreeSpace == "" {
		c.MergerFS.MinFreeSpace = "150G"
	}
	if c.MergerFS.MoveOnENOSPC == "" || strings.Contains(c.MergerFS.MoveOnENOSPC, ",") {
		c.MergerFS.MoveOnENOSPC = "true"
	}
	if c.MergerFS.CacheFiles == "" {
		c.MergerFS.CacheFiles = "partial"
	}
	if len(c.Tiers) == 0 {
		return fmt.Errorf("config must define at least one tier")
	}

	seenID := make(map[string]bool)
	maxRank := 0
	for i := range c.Tiers {
		t := &c.Tiers[i]
		if t.ID == "" {
			return fmt.Errorf("tier[%d] missing id", i)
		}
		if seenID[t.ID] {
			return fmt.Errorf("duplicate tier id %q", t.ID)
		}
		seenID[t.ID] = true
		t.MountPoint = filepath.Clean(t.MountPoint)
		if t.StorageRoot == "" {
			t.StorageRoot = filepath.Join(t.MountPoint, "storage")
		} else {
			t.StorageRoot = filepath.Clean(t.StorageRoot)
		}
		if c.Events.Dir != "" && isWithin(c.Events.Dir, t.StorageRoot) {
			return fmt.Errorf("events.dir %s must not be inside storage_root of tier %s", c.Events.Dir, t.ID)
		}
		t.MergerFSMode = strings.ToUpper(strings.TrimSpace(t.MergerFSMode))
		if t.MergerFSMode == "" {
			switch {
			case t.ReadOnly:
				t.MergerFSMode = "RO"
			case t.FSType == "juicefs":
				t.MergerFSMode = "NC"
			default:
				t.MergerFSMode = "RW"
			}
		}
		switch t.MergerFSMode {
		case "RW", "NC", "RO":
		default:
			return fmt.Errorf("tier %s invalid mergerfs_mode %q (must be RW, NC, or RO)", t.ID, t.MergerFSMode)
		}
		if t.ReadOnly && t.MergerFSMode != "RO" {
			return fmt.Errorf("tier %s has read_only=true so mergerfs_mode must be RO (got %q)", t.ID, t.MergerFSMode)
		}
		if t.MinFreeBytes != "" {
			v, err := humanize.ParseBytes(t.MinFreeBytes)
			if err != nil {
				return fmt.Errorf("tier %s invalid min_free_bytes %q: %w", t.ID, t.MinFreeBytes, err)
			}
			t.MinFreeBytesParsed = v
		}
		if t.MinUnallocatedBytes != "" {
			v, err := humanize.ParseBytes(t.MinUnallocatedBytes)
			if err != nil {
				return fmt.Errorf("tier %s invalid min_unallocated_bytes %q: %w", t.ID, t.MinUnallocatedBytes, err)
			}
			t.MinUnallocatedBytesParsed = v
		}
		if t.MinFileSize != "" {
			v, err := humanize.ParseBytes(t.MinFileSize)
			if err != nil {
				return fmt.Errorf("tier %s invalid min_file_size %q: %w", t.ID, t.MinFileSize, err)
			}
			if v > math.MaxInt64 {
				return fmt.Errorf("tier %s invalid min_file_size %q: too large", t.ID, t.MinFileSize)
			}
			t.MinFileSizeParsed = int64(v)
		}
		if t.RecallSmallFiles {
			if t.MinFileSizeParsed == 0 {
				return fmt.Errorf("tier %s recall_small_files requires min_file_size", t.ID)
			}
			if t.ReadOnly {
				return fmt.Errorf("tier %s is read_only, so recall_small_files cannot remove files from it", t.ID)
			}
		}
		if t.ProbeTimeout != "" {
			d, err := time.ParseDuration(t.ProbeTimeout)
			if err != nil || d <= 0 || d > 5*time.Minute {
				return fmt.Errorf("tier %s invalid probe_timeout %q (a duration between 1s and 5m, e.g. 10s)", t.ID, t.ProbeTimeout)
			}
			if !t.IsNetwork() {
				return fmt.Errorf("tier %s sets probe_timeout, which only applies to network tiers (fs_type nfs)", t.ID)
			}
			t.probeTimeoutParsed = d
		}
		t.IOGroup = strings.TrimSpace(t.IOGroup)
		if t.MaxConcurrentReads < 0 {
			return fmt.Errorf("tier %s invalid max_concurrent_reads %d (must be >= 0)", t.ID, t.MaxConcurrentReads)
		}
		if t.MaxConcurrentWrites < 0 {
			return fmt.Errorf("tier %s invalid max_concurrent_writes %d (must be >= 0)", t.ID, t.MaxConcurrentWrites)
		}
		if t.WalkConcurrency < 0 || t.WalkConcurrency > MaxWalkConcurrency {
			return fmt.Errorf("tier %s invalid walk_concurrency %d (must be 0..%d)", t.ID, t.WalkConcurrency, MaxWalkConcurrency)
		}
		if t.IsNetwork() {
			if t.MinUnallocatedPct > 0 || t.MinUnallocatedBytes != "" || t.BeesUnit != "" {
				return fmt.Errorf("tier %s (fs_type=%s) cannot use min_unallocated_pct, min_unallocated_bytes or bees_unit: Btrfs space and bees are managed on the server", t.ID, t.FSType)
			}
		}
		if t.FSType == "btrfs" && t.MinUnallocatedPct <= 0 {
			t.MinUnallocatedPct = 5.0
		}
		if !t.ReadOnly && t.HighWatermarkPct <= 0 {
			t.HighWatermarkPct = 88.0
		}
		if !t.ReadOnly && t.LowWatermarkPct <= 0 {
			t.LowWatermarkPct = t.HighWatermarkPct - 6.0
		}
		if !t.ReadOnly {
			if t.PromoteCeilingPct <= 0 {
				t.PromoteCeilingPct = t.LowWatermarkPct
			} else if t.PromoteCeilingPct < t.LowWatermarkPct || t.PromoteCeilingPct > t.HighWatermarkPct {
				return fmt.Errorf("tier %s promote_ceiling_pct %.1f must be between low_watermark_pct %.1f and high_watermark_pct %.1f",
					t.ID, t.PromoteCeilingPct, t.LowWatermarkPct, t.HighWatermarkPct)
			}
		}
		if t.Rank > maxRank {
			maxRank = t.Rank
		}
		for j := range t.PrestageMappings {
			m := &t.PrestageMappings[j]
			m.SourceSubdir = strings.Trim(filepath.ToSlash(strings.TrimSpace(m.SourceSubdir)), "/")
			if m.SourceSubdir == "" || m.SourceSubdir == "." {
				return fmt.Errorf("tier %s prestage_mappings[%d] missing source_subdir", t.ID, j)
			}
			m.TargetPrefix = strings.Trim(filepath.ToSlash(strings.TrimSpace(m.TargetPrefix)), "/")
		}
	}

	seenRules := make(map[string]bool, len(c.Rules))
	for i := range c.Rules {
		r := &c.Rules[i]
		r.Name = strings.TrimSpace(r.Name)
		if r.Name == "" {
			return fmt.Errorf("rule[%d] missing name", i)
		}
		if seenRules[r.Name] {
			return fmt.Errorf("duplicate rule name %q", r.Name)
		}
		seenRules[r.Name] = true
		if r.MinTierRank < 0 {
			return fmt.Errorf("rule %q invalid min_tier_rank %d (must be >= 0)", r.Name, r.MinTierRank)
		}
		if r.MaxTierRank < r.MinTierRank {
			return fmt.Errorf("rule %q max_tier_rank (%d) < min_tier_rank (%d)", r.Name, r.MaxTierRank, r.MinTierRank)
		}
		if len(r.PathPrefixes) == 0 && len(r.Extensions) == 0 && strings.TrimSpace(r.MaxSizeBytes) == "" {
			return fmt.Errorf("rule %q must specify at least one matcher (path_prefixes, extensions, or max_size_bytes)", r.Name)
		}
		for j, p := range r.PathPrefixes {
			norm := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(p)), "/")
			if norm == "" || norm == "." {
				return fmt.Errorf("rule %q contains empty path_prefixes entry", r.Name)
			}
			r.PathPrefixes[j] = norm
		}
		for j, ext := range r.Extensions {
			ext = strings.ToLower(strings.TrimSpace(ext))
			if ext == "" || ext == "." {
				return fmt.Errorf("rule %q contains empty extensions entry", r.Name)
			}
			if !strings.HasPrefix(ext, ".") {
				ext = "." + ext
			}
			r.Extensions[j] = ext
		}
		if r.MaxSizeBytes != "" {
			v, err := humanize.ParseBytes(r.MaxSizeBytes)
			if err != nil {
				return fmt.Errorf("rule %q invalid max_size_bytes %q: %w", r.Name, r.MaxSizeBytes, err)
			}
			r.MaxSizeBytesParsed = int64(v)
		}
	}

	if c.Heat.HalfLifeHours <= 0 {
		c.Heat.HalfLifeHours = 168.0
	}
	if c.Heat.FlushIntervalSec <= 0 {
		c.Heat.FlushIntervalSec = 5
	}
	if c.Heat.PromoteScoreThreshold <= 0 {
		c.Heat.PromoteScoreThreshold = 3.0
	}
	if c.Heat.HotScoreThreshold <= 0 {
		c.Heat.HotScoreThreshold = 6.0
	}
	if c.Heat.PromoteTargetRank < 0 {
		c.Heat.PromoteTargetRank = 1
	}
	if c.Heat.PrestageSeasonThreshold > 0 && c.Heat.PrestageLookaheadCount <= 0 {
		c.Heat.PrestageLookaheadCount = 6
	}

	if c.Mover.MinFileAgeMinutes <= 0 {
		c.Mover.MinFileAgeMinutes = 60
	}
	if c.Mover.MaxBytesPerRun != "" {
		v, err := humanize.ParseBytes(c.Mover.MaxBytesPerRun)
		if err != nil {
			return fmt.Errorf("invalid mover.max_bytes_per_run %q: %w", c.Mover.MaxBytesPerRun, err)
		}
		c.Mover.MaxBytesPerRunParsed = v
	}
	if c.Mover.MaxRecallFilesPerRun < 0 {
		return fmt.Errorf("invalid mover.max_recall_files_per_run %d (must be >= 0)", c.Mover.MaxRecallFilesPerRun)
	}
	if c.Mover.MaxRecallFilesPerRun == 0 {
		c.Mover.MaxRecallFilesPerRun = 20000
	}
	if c.Mover.MaxConcurrentMoves < 0 {
		return fmt.Errorf("invalid mover.max_concurrent_moves %d (must be >= 0)", c.Mover.MaxConcurrentMoves)
	}
	c.Mover.MaxRunDurationParsed = 0
	if v := strings.TrimSpace(c.Mover.MaxRunDuration); v != "" && v != "0" {
		d, err := time.ParseDuration(v)
		if err != nil || d < 0 {
			return fmt.Errorf("invalid mover.max_run_duration %q (a duration such as 4h or 90m; empty or 0 for no limit)", c.Mover.MaxRunDuration)
		}
		c.Mover.MaxRunDurationParsed = d
	}
	c.Mover.ProgressIntervalParsed = time.Minute
	if v := strings.TrimSpace(c.Mover.ProgressInterval); v == "0" {
		c.Mover.ProgressIntervalParsed = 0
	} else if v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < 5*time.Second {
			return fmt.Errorf("invalid mover.progress_interval %q (a duration of at least 5s such as 60s, or 0 for off)", c.Mover.ProgressInterval)
		}
		c.Mover.ProgressIntervalParsed = d
	}
	switch c.Mover.IdleSource = strings.ToLower(strings.TrimSpace(c.Mover.IdleSource)); c.Mover.IdleSource {
	case "":
		c.Mover.IdleSource = IdleSourceAtime
	case IdleSourceAtime, IdleSourceHeat:
	default:
		return fmt.Errorf("invalid mover.idle_source %q (atime or heat)", c.Mover.IdleSource)
	}
	for i, ext := range c.Mover.SkipExtensions {
		c.Mover.SkipExtensions[i] = strings.ToLower(ext)
	}
	return nil
}

// IOGroupMaxConcurrentReads returns the effective concurrent read limit for each io_group.
// When multiple tiers share an io_group, the tightest (minimum) limit across those tiers wins so
// grouping tiers never widens concurrency past a member tier's limit.
func (c *Config) IOGroupMaxConcurrentReads() map[string]int {
	return c.ioGroupLimits(TierConfig.EffectiveMaxConcurrentReads)
}

// IOGroupMaxConcurrentWrites returns the effective concurrent write limit for each io_group, the tightest
// max_concurrent_writes across the group's tiers.
func (c *Config) IOGroupMaxConcurrentWrites() map[string]int {
	return c.ioGroupLimits(TierConfig.EffectiveMaxConcurrentWrites)
}

// IOGroupFullDuplex returns, for each io_group, whether every tier in it sets full_duplex.
func (c *Config) IOGroupFullDuplex() map[string]bool {
	duplex := make(map[string]bool, len(c.Tiers))
	for _, t := range c.Tiers {
		g := t.EffectiveIOGroup()
		if cur, ok := duplex[g]; !ok || cur {
			duplex[g] = t.FullDuplex
		}
	}
	return duplex
}

func (c *Config) ioGroupLimits(limitOf func(TierConfig) int) map[string]int {
	limits := make(map[string]int, len(c.Tiers))
	for _, t := range c.Tiers {
		g := t.EffectiveIOGroup()
		if g == "" {
			continue
		}
		r := limitOf(t)
		if cur, ok := limits[g]; !ok || r < cur {
			limits[g] = r
		}
	}
	return limits
}

// VerifyBlake3NFSEnabled reports whether moves into an NFS tier read the file back to check its digest.
func (m MoverConfig) VerifyBlake3NFSEnabled() bool {
	return m.VerifyBlake3NFS == nil || *m.VerifyBlake3NFS
}

// EffectiveMaxConcurrentMoves returns the maximum number of parallel moves for a mover run.
// When mover.max_concurrent_moves is 0 (unset), it computes the maximum moves the configured
// io_groups can sustain simultaneously given exclusive destination writes and each group's read limit
// (minimum 1; reduces to len(groups)/2 when all groups have max_concurrent_reads <= 1), or that a single
// source group can feed one destination group allowing max_concurrent_writes, whichever is more.
func (c *Config) EffectiveMaxConcurrentMoves() int {
	if c.Mover.MaxConcurrentMoves > 0 {
		return c.Mover.MaxConcurrentMoves
	}
	limits := c.IOGroupMaxConcurrentReads()
	gCount := len(limits)
	if gCount < 2 {
		return 1
	}
	reads := make([]int, 0, gCount)
	for _, r := range limits {
		reads = append(reads, r)
	}
	sort.Slice(reads, func(i, j int) bool { return reads[i] > reads[j] })
	best := 1
	sumReads := 0
	for k := 1; k < gCount; k++ {
		sumReads += reads[k-1]
		if parallel := min(gCount-k, sumReads); parallel > best {
			best = parallel
		}
	}
	for dg, w := range c.IOGroupMaxConcurrentWrites() {
		for sg, r := range limits {
			if sg != dg {
				best = max(best, min(r, w))
			}
		}
	}
	return best
}

// AllowedRankRange evaluates rules in order and returns [minRank, maxRank] for relPath + size.
func (c *Config) AllowedRankRange(relPath string, size int64) (minRank int, maxRank int, matchedRule string) {
	maxConfigured := 0
	for _, t := range c.Tiers {
		if !t.ReadOnly && t.Rank > maxConfigured {
			maxConfigured = t.Rank
		}
	}
	relSlash := strings.TrimPrefix(filepath.ToSlash(relPath), "/")
	ext := strings.ToLower(filepath.Ext(relSlash))

	for _, r := range c.Rules {
		prefixMatch := len(r.PathPrefixes) == 0
		for _, p := range r.PathPrefixes {
			if matchesPathPrefix(relSlash, p) {
				prefixMatch = true
				break
			}
		}
		if !prefixMatch {
			continue
		}

		extMatch := len(r.Extensions) == 0
		for _, e := range r.Extensions {
			if ext == e {
				extMatch = true
				break
			}
		}
		if !extMatch {
			continue
		}

		if r.MaxSizeBytesParsed > 0 && size > r.MaxSizeBytesParsed {
			continue
		}

		hi := r.MaxTierRank
		if hi > maxConfigured {
			hi = maxConfigured
		}
		return r.MinTierRank, hi, r.Name
	}

	return 0, maxConfigured, "default"
}

func matchesPathPrefix(relSlash, prefix string) bool {
	if strings.HasSuffix(prefix, "/") {
		return strings.HasPrefix(relSlash, prefix)
	}
	return relSlash == prefix || strings.HasPrefix(relSlash, prefix+"/")
}

// SystemdMountUnitName converts an absolute mountpoint path into its escaped systemd `.mount` unit name
// (matching `systemd-escape -p --suffix=mount <path>`).
func SystemdMountUnitName(mountPoint string) string {
	clean := filepath.Clean(mountPoint)
	if clean == "/" {
		return "-.mount"
	}
	trimmed := strings.Trim(clean, "/")
	var b strings.Builder
	for i := 0; i < len(trimmed); i++ {
		ch := trimmed[i]
		switch {
		case ch == '/':
			b.WriteByte('-')
		case (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == ':' || ch == '_':
			b.WriteByte(ch)
		case ch == '.' && i > 0:
			b.WriteByte(ch)
		default:
			fmt.Fprintf(&b, `\x%02x`, ch)
		}
	}
	b.WriteString(".mount")
	return b.String()
}

// MergerFSBranchSpec builds the colon-separated `/path=MODE` branch string in configured tier order.
func (c *Config) MergerFSBranchSpec() string {
	parts := make([]string, 0, len(c.Tiers))
	for _, t := range c.Tiers {
		parts = append(parts, fmt.Sprintf("%s=%s", t.StorageRoot, t.MergerFSMode))
	}
	return strings.Join(parts, ":")
}

// ActiveMergerFSBranchSpec builds a live MergerFS branch string containing only currently mounted tiers.
// If a required (non-optional) tier is unmounted, it returns an error instead of stripping hot tiers.
func (c *Config) ActiveMergerFSBranchSpec(checkMounted func(TierConfig) error) (spec string, skipped []string, err error) {
	parts := make([]string, 0, len(c.Tiers))
	for _, t := range c.Tiers {
		if checkMounted != nil && t.RequiresMountPoint() {
			if mErr := checkMounted(t); mErr != nil {
				if !t.IsOptional() {
					return "", nil, fmt.Errorf("required tier %s (%s) is not mounted: %w", t.ID, t.MountPoint, mErr)
				}
				skipped = append(skipped, t.ID)
				continue
			}
		}
		parts = append(parts, fmt.Sprintf("%s=%s", t.StorageRoot, t.MergerFSMode))
	}
	if len(parts) == 0 {
		return "", skipped, fmt.Errorf("no mounted MergerFS branches available")
	}
	return strings.Join(parts, ":"), skipped, nil
}

// RequiredMergerFSBranchSpec builds the initial boot-safe `/path=MODE` branch string containing only
// non-optional required tiers (falling back to all tiers if every tier is marked optional).
// Optional tiers (USB hubs, iSCSI, JuiceFS) are attached dynamically post-mount by `g33k-mergerfs-sync.service`
// so `mnt-storage.mount` never fails at boot when an optional mountpoint is offline or empty.
func (c *Config) RequiredMergerFSBranchSpec() string {
	parts := make([]string, 0, len(c.Tiers))
	for _, t := range c.Tiers {
		if !t.IsOptional() {
			parts = append(parts, fmt.Sprintf("%s=%s", t.StorageRoot, t.MergerFSMode))
		}
	}
	if len(parts) == 0 {
		return c.MergerFSBranchSpec()
	}
	return strings.Join(parts, ":")
}

// MergerFSFstabLine renders a boot-safe `/etc/fstab` line starting with core required branches, plus `_netdev`
// (to place the union in `remote-fs.target` without `local-fs.target` ordering cycles) and explicit
// `x-systemd.requires=` / `x-systemd.after=` dependencies for fstab-backed tier mounts.
func (c *Config) MergerFSFstabLine() string {
	var systemdDeps []string
	seenUnits := make(map[string]bool)
	for _, t := range c.Tiers {
		if t.FSType == "juicefs" {
			// JuiceFS volumes are managed by g33k-juicefs@.service and live-synced via g33k-mergerfs-sync.service
			continue
		}
		unit := SystemdMountUnitName(t.MountPoint)
		if seenUnits[unit] {
			continue
		}
		seenUnits[unit] = true
		if !t.IsOptional() {
			systemdDeps = append(systemdDeps, "x-systemd.requires="+unit)
		}
		systemdDeps = append(systemdDeps, "x-systemd.after="+unit)
	}
	depSuffix := ""
	if len(systemdDeps) > 0 {
		depSuffix = "," + strings.Join(systemdDeps, ",")
	}
	opts := fmt.Sprintf(
		"defaults,_netdev,nofail,allow_other,cache.files=%s,dropcacheonclose=false,passthrough.io=%s,category.create=%s,func.getattr=ff,cache.statfs=60,cache.attr=10,cache.entry=10,cache.negative_entry=10,moveonenospc=%s,minfreespace=%s,inodecalc=hybrid-hash,noforget,fsname=g33k-storage%s",
		c.MergerFS.CacheFiles,
		c.MergerFS.PassthroughIO,
		c.MergerFS.CreatePolicy,
		c.MergerFS.MoveOnENOSPC,
		c.MergerFS.MinFreeSpace,
		depSuffix,
	)
	return fmt.Sprintf("%s  %s  fuse.mergerfs  %s  0 0", c.RequiredMergerFSBranchSpec(), c.MergedMount, opts)
}

// Warnings returns operator warnings for risky-but-valid configuration choices.
func (c *Config) Warnings() []string {
	var warns []string
	for _, t := range c.Tiers {
		if t.FSType == "juicefs" && t.MergerFSMode == "RW" {
			warns = append(warns, fmt.Sprintf(
				"tier %q (fs_type=juicefs) has mergerfs_mode=RW: if local tiers drop below min_free_space (%s), live torrents/unpacks will write random chunks directly over WAN to S3",
				t.ID, c.MergerFS.MinFreeSpace,
			))
		}
		if t.IsNetwork() {
			if !t.IsOptional() {
				warns = append(warns, fmt.Sprintf(
					"tier %q (fs_type=%s) is not optional: if the server stops answering it cannot be dropped from MergerFS, and every access to %s blocks until it is back",
					t.ID, t.FSType, c.MergedMount,
				))
			}
			if t.MergerFSMode == "RW" {
				warns = append(warns, fmt.Sprintf(
					"tier %q (fs_type=%s) has mergerfs_mode=RW: new files may be created on the network share; NC keeps placement to the mover",
					t.ID, t.FSType,
				))
			}
		}
		if t.MinFileSizeParsed > 0 {
			if t.ReadOnly {
				warns = append(warns, fmt.Sprintf("tier %q has min_file_size but is read_only: it never receives files, so the setting has no effect", t.ID))
			}
			if t.RecallSmallFiles && !c.hasFasterTierForSmallFiles(t) {
				warns = append(warns, fmt.Sprintf("tier %q recall_small_files has no effect: no faster writable tier accepts smaller files", t.ID))
			}
			if usesDecimalUnit(t.MinFileSize) {
				warns = append(warns, fmt.Sprintf(
					"tier %q min_file_size %q is a decimal unit (%d bytes): use KiB/MiB/GiB to match a power-of-two block size",
					t.ID, t.MinFileSize, t.MinFileSizeParsed,
				))
			}
		}
	}

	maxRank := 0
	for _, t := range c.Tiers {
		if !t.ReadOnly && t.Rank > maxRank {
			maxRank = t.Rank
		}
	}
	warnGap := func(what string, lo, hi int) {
		if hi > maxRank {
			hi = maxRank
		}
		if floor := c.smallestAcceptedSize(lo, hi); floor > 0 {
			warns = append(warns, fmt.Sprintf(
				"%s (ranks %d..%d): every writable tier in range sets min_file_size, so files under %d bytes have no tier that accepts them and stay where they are",
				what, lo, hi, floor,
			))
		}
	}
	for _, r := range c.Rules {
		warnGap(fmt.Sprintf("rule %q", r.Name), r.MinTierRank, r.MaxTierRank)
	}
	warnGap("default placement", 0, maxRank)

	// Tiers that share an io_group share its concurrency limits; the tightest one wins (IOGroupMaxConcurrent*).
	warnGroupClamp := func(setting string, limitOf func(TierConfig) int) {
		type limitRange struct{ lo, hi int }
		var groupOrder []string
		groupRanges := make(map[string]limitRange, len(c.Tiers))
		for _, t := range c.Tiers {
			g := t.EffectiveIOGroup()
			if g == "" {
				continue
			}
			r := limitOf(t)
			cur, ok := groupRanges[g]
			if !ok {
				groupOrder = append(groupOrder, g)
				groupRanges[g] = limitRange{lo: r, hi: r}
				continue
			}
			cur.lo = min(cur.lo, r)
			cur.hi = max(cur.hi, r)
			groupRanges[g] = cur
		}
		for _, g := range groupOrder {
			if gr := groupRanges[g]; gr.lo != gr.hi {
				warns = append(warns, fmt.Sprintf(
					"io_group %q has tiers with different %s (%d vs %d): clamped to %d across the shared group",
					g, setting, gr.lo, gr.hi, gr.lo,
				))
			}
		}
	}
	warnGroupClamp("max_concurrent_reads", TierConfig.EffectiveMaxConcurrentReads)
	warnGroupClamp("max_concurrent_writes", TierConfig.EffectiveMaxConcurrentWrites)
	return warns
}

func (c *Config) hasFasterTierForSmallFiles(from TierConfig) bool {
	for _, t := range c.Tiers {
		if !t.ReadOnly && t.Rank < from.Rank && t.MinFileSizeParsed < from.MinFileSizeParsed {
			return true
		}
	}
	return false
}

// smallestAcceptedSize returns the lowest min_file_size among writable tiers with rank in [lo, hi]
// (0 when any of them is unlimited, or when there are none).
func (c *Config) smallestAcceptedSize(lo, hi int) int64 {
	floor := int64(-1)
	for _, t := range c.Tiers {
		if t.ReadOnly || t.Rank < lo || t.Rank > hi {
			continue
		}
		if floor < 0 || t.MinFileSizeParsed < floor {
			floor = t.MinFileSizeParsed
		}
	}
	return max(floor, 0)
}

// usesDecimalUnit reports whether a size string uses a power-of-1000 unit (4MB, 4M) rather than 4MiB or plain bytes.
func usesDecimalUnit(s string) bool {
	unit := strings.ToLower(strings.TrimLeft(strings.TrimSpace(s), "0123456789., "))
	return unit != "" && unit != "b" && !strings.Contains(unit, "i")
}
