<img src="assets/icon.svg" width="64" height="64" alt="">

# g33k-storage

Unified, multi-tier, deduplicated Linux storage orchestrator built around **MergerFS 2.40+** (Linux 6.12+ FUSE passthrough), fault-isolated **Btrfs** pools, **JuiceFS** S3 cloud archiving, a `fanotify` + `relatime` EWMA read-heat engine, and coordinated `beesd` + BLAKE3 deduplication.

- **Architecture & 5-Tier Reference Topology (`nas01`):** [docs/architecture.md](docs/architecture.md)
- **Example Configuration:** [configs/g33k-storage.example.yaml](configs/g33k-storage.example.yaml)
- **Boot-Safe `/etc/fstab` Snippet:** [configs/fstab.example.snippet](configs/fstab.example.snippet)
- **Systemd Units & Drop-Ins:** [configs/systemd/](configs/systemd/)
- **Kernel & USB-NVMe Tuning Snippets:** [configs/sysctl-90-g33k-dirty-writeback.conf](configs/sysctl-90-g33k-dirty-writeback.conf), [configs/sysctl-90-g33k-dual-nic-arp.example.conf](configs/sysctl-90-g33k-dual-nic-arp.example.conf), [configs/udev/90-usb-nvme-unmap-qd.rules](configs/udev/90-usb-nvme-unmap-qd.rules)

---

## Highlights

- **Single Namespace, Fault-Isolated Tiers:** Merges `/mnt/<tier>/storage` across NVMe, SATA SSD, USB SSD, iSCSI/SAS HDD, NFS shares (probed before use and dropped live while they hang), and encrypted S3 JuiceFS (`NC` / `RO`) under `/mnt/storage` with Linux 6.12+ `passthrough.io=rw` near-native throughput.
- **Strict Policy & Waterfall Engine:** Top-to-bottom path/extension/size rules (`AND` across fields, `OR` within lists), watermark-driven aging (`Tier 0 → 1 → 2 → 3 → 4`), emergency `min_free_bytes` age bypass, and multi-path hardlink preservation.
- **Scanner-Proof `fanotify` Heat Daemon (`heatd`):** Tracks genuine file reads via `FAN_CLOSE_NOWRITE` while ignoring background scanners (`beesd`, `ffprobe`, `mediainfo`, `rsync`, `tdarr`), driving automatic Cold → Warm/Hot promotions and **cursor-aware TV season lookahead pre-staging**.
- **Btrfs & Deduplication Safety:** Gates `beesd` on Btrfs unallocated space (`>5%`) to prevent metadata `ENOSPC`, pauses `beesd` during mover runs, verifies moves end-to-end with **BLAKE3**, cleans cross-tier shadow duplicates, and routes around degraded read-only pools.
- **N-Way Critical Config Mirror (`sync-critical`):** Replicates small critical host configs and JuiceFS encryption keys (`0700`) across all healthy local Btrfs pools outside `/storage`.

---

## Build & Test

Compiles to a single static Linux `amd64` binary (`CGO_ENABLED=0`) with zero external runtime library dependencies:

```bash
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/g33k-storage ./cmd/g33k-storage
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/g33k-statsd ./cmd/g33k-statsd
CGO_ENABLED=0 go test -v ./...
```

---

## Quickstart

1. Install the binary and copy the example configuration:
   ```bash
   sudo install -m 0755 bin/g33k-storage /usr/local/bin/g33k-storage
   sudo mkdir -p /etc/g33k-storage
   sudo cp configs/g33k-storage.example.yaml /etc/g33k-storage/config.yaml
   ```
2. Edit `/etc/g33k-storage/config.yaml` for your tier mountpoints and validate strictly:
   ```bash
   g33k-storage validate --config /etc/g33k-storage/config.yaml
   g33k-storage mergerfs fstab --config /etc/g33k-storage/config.yaml
   ```
3. Install the systemd units from [configs/systemd/](configs/systemd/), adjusting mount paths in them (e.g. `/mnt/nvme-hot`), and run `sudo systemctl daemon-reload`.
4. Create the state DB once. The live DB runs on a tmpfs and is restored from a snapshot at boot; services refuse to start without one, so a lost DB is never silently replaced by an empty one:
   ```bash
   sudo systemctl start 'run-g33k\x2dstorage-db.mount'
   sudo g33k-storage db init       # new installation
   sudo g33k-storage db snapshot
   ```
   When upgrading from a DB stored elsewhere, stop `g33k-heatd` and the mover, check the old DB, and publish it instead of running `db init`:
   ```bash
   sudo g33k-storage db check --path /path/to/old/state.db
   sudo g33k-storage db snapshot --from /path/to/old/state.db
   ```
5. Enable the state DB, its hourly snapshots, the read-heat collector and the nightly mover timer:
   ```bash
   sudo systemctl enable --now g33k-statedb.service g33k-statedb-snapshot.timer
   sudo systemctl enable --now g33k-heatd.service g33k-mover.timer
   ```

---

## Watermarks

Each writable tier has a `high_watermark_pct`, a `low_watermark_pct` and an optional `promote_ceiling_pct`:

- **Demotions** start when a tier goes over its high watermark (or under `min_free_bytes`) and move its coldest aged files down until it reaches the low watermark. A demotion may fill the slower tier up to that tier's high watermark.
- **Moves into a faster tier** (heat promotions, recalls, upward policy moves) stop at the destination's `promote_ceiling_pct`, which defaults to its low watermark. The room between low and high stays free for new writes (MergerFS, containers) instead of being refilled by promotions. Set it up to the high watermark to fill a tier with hot files instead. Files rescued from a read-only or degraded tier may still fill to the high watermark.
- **`mover.proactive_drain: true`** also demotes aged cold files from tiers that are between their low and high watermark, down to the low watermark. These moves only go to tiers that stay at or below their own low watermark, so a drain never starts a demotion further down, and they run last so they only use what is left of `max_bytes_per_run`. Their reason in `plan`/events starts with `proactive drain:`.

A file's idle age, which `mover.min_demote_idle_days` is compared with, counts by default from the later of its atime and mtime (`mover.idle_source: atime`). Any read moves atime, including scanners, hashing and sorting jobs (on a `relatime` mount at most once a day), so one bulk read keeps a whole tier from demoting for `min_demote_idle_days`. With `mover.idle_source: heat` it counts from the later of mtime and the last read heatd recorded for any of the file's names instead. heatd leaves out `heat.ignore_comms` and `heat.ignore_cgroup_substrings`, so only real reads count. Reads made while heatd was not running are not seen.

## Minimum File Size per Tier

Files smaller than an object store's block size each become one small object, which makes uploads slow and deletes expensive. Set `min_file_size` on a tier to keep the mover from placing them there:

```yaml
tiers:
  - id: s3-archive
    min_file_size: 4MiB   # exactly 4 MiB is allowed; unset or 0 = no limit
```

- **Units:** `4MiB` is 4,194,304 bytes; `4MB` and `4M` are 4,000,000 (`validate` warns).
- **Applies to every mover destination:** policy moves, demotions, promotions and the emergency `min_free_bytes` age bypass. A refused file goes to the next allowed tier that takes it, or stays put. Other files are unaffected.
- **Rules still apply:** the minimum never widens a rule's rank range. `validate` warns when a rule's range contains no tier that accepts small files.
- **Files already on the tier** are left alone by default. Heat promotion and policy rules still apply to them, but once moved off they cannot return. See [recall](#recalling-small-files) to move them off.
- **Hardlinks** count once, by inode size.
- **Mover only:** MergerFS file creation (`mergerfs_mode: RW`, `moveonenospc`) and manual copies are not checked.
- **Space:** refused files stay on faster tiers. If a faster tier holds mostly small files, the mover may be unable to bring it below its watermark.
- **Visibility:** `plan` and `run` print one summary line per tier with files held back, rerouted, already present and recalled (`plan --json`: `min_file_size_stats`). Held and rerouted cover only files considered in that pass, so they are not a full inventory. `status` shows the configured minimum; `match-rule --size` shows which tiers a size is too small for.
- **Upgrading:** older binaries reject the unknown key, so install the new binary before the new config, and remove the key before rolling back.

### Recalling Small Files

`recall_small_files: true` on any writable tier with a `min_file_size` makes the mover promote files that are already there but too small, to the nearest faster tier that the rules allow, that accepts the size and that has room. Enable it permanently in the config, or for one run:

```bash
sudo g33k-storage plan --recall-small-files s3-archive   # preview
sudo g33k-storage run --recall-small-files s3-archive --max-bytes 10GiB
```

- Runs last and smallest file first, after demotions have made room. Destination watermarks and `min_free_bytes` always hold, so nothing is recalled to a full tier.
- Limited by `mover.max_recall_files_per_run` (default 20000). Up to 10% of `max_bytes_per_run` is reserved for recalls, so a demotion backlog cannot starve them; the total still never exceeds `max_bytes_per_run`.
- Skips empty files, files modified within `min_file_age_minutes`, shadowed paths, files with hardlinks outside the tier's `storage_root`, and degraded or read-only tiers.
- Every recalled file is read back from the tier. On JuiceFS the objects are deleted only after the volume's trash retention expires.
- It removes one object per small file. A large file still uses one object per block, so on a volume that also stores large files most objects remain; only a larger block size (fixed when the volume is formatted) reduces those.

---

## Network Tiers (NFS)

A tier with `fs_type: nfs` is a share mounted from another machine, typically hard-mounted so that a short outage
pauses I/O instead of failing it. A hard mount never returns an error: every access waits until the server is back.
So that one unreachable server cannot freeze the whole pool:

```yaml
  - id: nas
    rank: 3
    mount_point: /mnt/nas
    storage_root: /mnt/nas        # the export itself may be the storage directory
    fs_type: nfs
    mergerfs_mode: NC             # recommended: only the mover places files there
    probe_timeout: 10s            # default
```

- **Probe before use.** Before the planner, mover, heatd, audit, dedup or `status` touches the tier, it checks the
  mount table (no file system access) and then runs `statfs` plus a directory listing in a child process, killed after
  `probe_timeout`. A tier that does not answer is skipped like an unmounted one. Good answers are trusted for 30 s.
- **`g33k-storage mergerfs watch`** runs as a service. Every `--interval` (15s) it checks all tiers, drops a failing
  optional tier from MergerFS at once, and re-attaches it after `--recover-after` (3) good checks in a row. It also
  re-attaches an optional tier that is mounted later, like `mergerfs sync`.
- Network tiers are optional by default, never receive `critical_sync` replicas, and reject `bees_unit` and
  `min_unallocated_pct`/`min_unallocated_bytes`: the server manages its own file system.
- **Limits.** Detection takes up to `interval + probe_timeout`. Calls already waiting on the server keep waiting until
  it is back. MergerFS serves its control file with the same threads as file access, so if every MergerFS thread is
  already waiting on the server, the branch cannot be dropped until one returns. A mover copy in progress waits too.

---

## Events

With `events.dir` set, g33k-storage appends one JSON object per line to `YYYY-MM-DD.ndjson` (UTC) in that directory, for dashboards and other readers:

| `type` | Content |
|---|---|
| `run_start`, `run_planned`, `run_end` | Every non-dry run, including runs that fail before moving anything. `run_end.status` is `ok`, `partial`, `failed`, `cancelled`, `drained` or `time_limit`; a drained or time-limited run also records `not_started`, the planned moves it left. |
| `move`, `move_failed`, `move_skipped` | One per move: cause, reason, rule, tiers and their ranks, size, paths, duration, error |
| `unit_result` | systemd's verdict on the service, for failed starts and kills |
| `tier_usage` | State and usage of every tier, from `g33k-events-usage.timer` |
| `tier_projection` | Usage of every tier once all pending moves are done, from `g33k-storage events projection` (see below) |

- Create the directory once, e.g. `install -d -m 2750 -g <reader group> <dir>`. It is never created automatically, so an unmounted filesystem cannot redirect events elsewhere.
- `(run_id, seq)` is unique, so files can be re-read safely. Skip blank and malformed lines, and ignore a last line without a newline until it is complete.
- Hardlinked names move together and share one event. A path that is not valid UTF-8 is `{"b64": "..."}` instead of a string.
- Recording is best effort: errors are logged once and never affect a move or the exit code. Events are not fsynced.
- Never test or take `lock_path` from a reader: it can make a starting run fail.

`g33k-storage events projection` plans the whole backlog, ignoring `max_bytes_per_run` and
`max_recall_files_per_run`, and records each tier's usage at plan time, projected usage, and bytes in and out. It takes
the same tier filter flags as `run`, and applies holds the same way. Planning scans every tier, so run it from a timer
that waits for the previous projection to finish (`OnUnitInactiveSec`), not every few minutes, and skip it while the
mover runs. `SIGTERM` or `SIGINT` stops the scan at once; the projection then records nothing and exits 0, so a
mover start that stops its unit does not mark it failed. The projection is a single pass: heat keeps changing, and files written later are not in it.

### Statistics daemon

`g33k-statsd` reads the events and serves totals and history as a web page at `/` and as JSON. It needs read access to the events, write access to its database directory, and no privileges.

```bash
g33k-statsd serve --events <dir> --db <dir>/stats.db --timezone Europe/London
```

| Endpoint | Content | Parameters |
|---|---|---|
| `/api/v1/summary` | Totals by outcome, direction and kind | `from`, `to` (days, inclusive), `kind` |
| `/api/v1/matrix` | Moved, from each tier to each tier | same |
| `/api/v1/daily` | Totals by day, outcome and direction | same |
| `/api/v1/moves` | Single moves, newest first | `outcome`, `kind`, `direction`, `src`, `dst`, `tier`, `run`, `from`, `to`, `limit`, `before` |
| `/api/v1/runs` | Runs and failed starts, newest first, with progress of a running one | `limit`, `before` |
| `/api/v1/usage`, `/api/v1/usage/daily` | Tiers now with `available_bytes` (what the mover may still place there) and its limit, the latest `projection` (stale after 4 hours), and tiers at the end of each day | `from`, `to` (daily only) |
| `/api/v1/status`, `/healthz` | State of the daemon itself | |

- **It has no access control and shows file names.** It listens on loopback by default; put it behind an authenticating proxy. If it can also be reached directly, pass `--hosts`, so that no website can read it through a visitor's browser.
- `--shared Name=tier,tier` shows tiers on one shared capacity together, without percentages of their own. Their available space is the largest of the volumes', since adding them up could count the same space twice. What other data uses of the shared capacity is not measured.
- Available space requires usage recorded by a `g33k-storage` that reports it. Until then the page shows "Not recorded yet".
- The page loads nothing from elsewhere and has no controls that change anything.
- Direction compares tier ranks: `up` is to a faster tier. Moves within a rank are `lateral`.
- Moves and runs are kept for a year, usage samples for 90 days, and daily totals forever. Totals older than the event files cannot be rebuilt: run `g33k-statsd backup --db <db> --to <dir>` daily.
- `g33k-statsd backfill --snapshot <state DB snapshot>` adds the moves made before events were recorded, as approximate. Run it once the first run was recorded; try `--dry-run` first.

---

## Stopping the Mover

| Signal | Effect |
|---|---|
| `SIGUSR1` | **Drain:** finish the move in progress, start no more, end with the normal exit code. During planning, the plan finishes and nothing is moved. |
| `SIGUSR2` | Log the planning progress now, every directory being read included (see [Planning progress](#planning-progress)). Changes nothing. |
| `SIGTERM`, `SIGINT` | Abort the copy in progress (the temp file is removed, the source is untouched) and exit 1. Also works while draining. During planning, the scan stops at once and the run ends `cancelled` at stage `plan`. |

```bash
sudo systemctl kill -s SIGUSR1 --kill-whom=main g33k-mover.service
```

The example unit passes `--drain-marker`, so a drained run skips `sync-critical` and `fstrim`. While a drained run is still finishing, a timer cannot start the next one: send `SIGTERM` if it has to end by a certain time.

### Planning progress

Planning scans every active tier in parallel, which can take hours on a large network tier. While it runs, the mover
logs its progress every `mover.progress_interval` (default `60s`, `0` turns it off) and records it as a
`plan_progress` event, which the statistics page shows on the running run:

```
[plan] 41m12s scanning: 4/5 tiers done, waiting on nfs-ds1813 · ETA ~38m00s (estimate)
[plan] nfs-ds1813 scanning 41m00s: 1.81M of ~4.41M files, 92.1k dirs, queue 3.41k, 16/16 busy, 1.1k files/s, 51 dirs/s · ETA ~38m00s
[plan]   nfs-ds1813 slow dir 3m12s (41k/80k entries): /mnt/ds1813/storage/...
[plan] nvme scanned: 120k files, 9k dirs in 1m05s (walk 1m00s, grouping 5s)
```

Each tier goes through `checking` (mount check and usage), `scanning`, `grouping` (sorting and grouping the files by
inode) and `done`; the plan through `starting` (loading heat), `scanning`, `planning` (the passes) and `done`. A worker
that has been on one directory for over a minute is logged as a slow dir. `SIGUSR2` logs every busy worker:

```bash
sudo systemctl kill -s SIGUSR2 --kill-whom=main g33k-mover.service
```

Only send it to a binary that knows it: without a handler, `SIGUSR2` ends a process. `--kill-whom=main` keeps it from
reaching the other processes of the unit.

The ETA is an estimate. Every complete scan of a run or projection (not of `plan` or `run --dry-run`) records each
tier's file and directory count and how long its walk and grouping took in the state DB (`plan_scans`, the last 50).
A tier's ETA is then the files left to its previous count at the rate of the last 5 minutes, plus its previous grouping
time; for the first 2 minutes it is the previous duration less the time so far. A tier past its previous count, or
never scanned before, has no ETA. The plan's ETA is the slowest tier's plus the previous planning passes. `run_planned`
carries the same per-tier times (`scan`, `passes_ms`), so the statistics page shows which tier made a plan slow.

The counters cost no syscalls: the walk updates a few atomic counters per directory, and the reports read them.

### Time limit

`mover.max_run_duration` (for example `4h`; empty or `0`, the default, means no limit) ends a run the way a drain
does once it has been moving files for that long: moves in progress finish, no more start, and the run exits with its
normal exit code. The time counts from the end of planning. The run ends with `run_end.status` `time_limit` and
`not_started` set, and logs `time limit: ... N planned move(s) left for the next run`, so whatever starts the next run
can tell a backlog is left. A long backlog is then worked off in several shorter runs, each planned with fresh usage,
heat and deletions, instead of one run moving for many hours on a plan made at its start.

Unlike `SIGUSR1`, the time limit leaves no drain marker, so `sync-critical` and `fstrim` still run after it. A drain is
asked for by someone now and then; the time limit ends every run while a backlog lasts, and skipping those steps would
then skip them for as long as the backlog lasts. The next mover start stops a trim that is still running, as usual.

### Free space while moving

A run reads the usage of the tiers it moves files into again right before its first move and then every 5 minutes,
and uses it to decide whether a move still fits (it waits for an earlier move off that tier, or skips with
`no_space` once such a move failed). The plan's usage is from before the scan, which can take an hour, and a run can
move for hours: deletions free room, and new files take it. Bytes that moves in progress have already written count
once. A tier that does not answer within 15 seconds keeps its last usage. Dry runs keep the plan's usage.

---

## CLI Reference

```bash
# 1. Strictly validate config.yaml schema, tiers, and rules (and test rule matching)
g33k-storage validate --config /etc/g33k-storage/config.yaml
g33k-storage match-rule --config /etc/g33k-storage/config.yaml --size 12MiB "photos/2026/IMG_001.jpg" "media/movies/Film/Film.mkv"

# 2. Inspect tier capacity, watermarks, Btrfs unallocated % & hidden resize slack
g33k-storage status --config /etc/g33k-storage/config.yaml   # --json for machine-readable output

# 3. Read-only pre-merge collision audit across pools (supports --pre-stage)
sudo g33k-storage audit-collisions --config /etc/g33k-storage/config.yaml --hash-local

# 4. Preview promotions, policy alignments, and waterfall demotions (moves nothing)
sudo g33k-storage plan --config /etc/g33k-storage/config.yaml
sudo g33k-storage plan --config /etc/g33k-storage/config.yaml --max-tier 3

# 5. Execute tiering pass (with optional dry-run, byte cap, or tier filters)
sudo g33k-storage run --config /etc/g33k-storage/config.yaml --dry-run
sudo g33k-storage run --config /etc/g33k-storage/config.yaml --max-bytes 250GiB
sudo g33k-storage run --config /etc/g33k-storage/config.yaml --max-tier 3
sudo g33k-storage run --config /etc/g33k-storage/config.yaml --exclude-tiers s3-archive,s3-legacy-ro
sudo g33k-storage run --config /etc/g33k-storage/config.yaml --include-tiers nvme-hot,sata-ssd,usb-ssd,nas-iscsi
sudo g33k-storage run --config /etc/g33k-storage/config.yaml --target-tiers sata-ssd,nas-iscsi
# Never move files INTO sata-ssd this run (it is still scanned and can still be drained as a source;
# moves that would have landed there fall through to the next rank)
sudo g33k-storage run --config /etc/g33k-storage/config.yaml --skip-target-tiers sata-ssd

# 5b. Same, but for every plan/run (timer runs too) until the hold expires or is released.
#     Holds live in target_holds_path (default /var/lib/g33k-storage/target-holds.json).
sudo g33k-storage hold sata-ssd --for 12h --reason "slow under sustained writes"
g33k-storage hold list
sudo g33k-storage release sata-ssd            # or: release --all
sudo g33k-storage run --ignore-holds          # bypass holds for one invocation

# 6. Generate boot-safe MergerFS fstab entry, live-sync mounted optional tiers once, or keep syncing them
#    (drops an unresponsive network tier and re-attaches it when it answers again)
g33k-storage mergerfs fstab --config /etc/g33k-storage/config.yaml
sudo g33k-storage mergerfs sync --config /etc/g33k-storage/config.yaml
sudo g33k-storage mergerfs watch --config /etc/g33k-storage/config.yaml --interval 15s --recover-after 3

# 7. Run the fanotify (FAN_CLOSE_NOWRITE) read-heat collector daemon
sudo g33k-storage heatd --config /etc/g33k-storage/config.yaml

# 8. Cross-tier BLAKE3 duplicate check + same-tier Btrfs FIDEDUPERANGE
sudo g33k-storage dedup --config /etc/g33k-storage/config.yaml --dry-run
sudo g33k-storage dedup --config /etc/g33k-storage/config.yaml --shadows-only --clean-shadows

# 9. Manually boost a cold-tier path to queue promotion on the next mover run
sudo g33k-storage boost --config /etc/g33k-storage/config.yaml "media/tv/Show/Season 01/S01E01.mkv"

# 10. Enforce >5% Btrfs unallocated-space safety gate on beesd
sudo g33k-storage bees-guard --config /etc/g33k-storage/config.yaml --enforce

# 11. Mirror critical host configs & keys across healthy local Btrfs pools
sudo g33k-storage sync-critical --config /etc/g33k-storage/config.yaml

# 12. State DB: verify, or publish a snapshot now
sudo g33k-storage db check --config /etc/g33k-storage/config.yaml
sudo g33k-storage db snapshot --config /etc/g33k-storage/config.yaml
```

---

## License

Released under the [MIT License](LICENSE).
