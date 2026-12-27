# g33k-storage Architecture Guide (`nas01` Reference 5-Tier Setup)

Unified, multi-tier, deduplicated storage architecture combining **MergerFS 2.40+** (Linux 6.12+ FUSE passthrough), isolated per-tier **Btrfs** pools, **JuiceFS** S3 cloud archiving, a hybrid `relatime` + `fanotify` EWMA read-heat engine, and coordinated `beesd` + BLAKE3 deduplication.

---

## 1. Core Architectural Principles

| Area | Design Choice | Why |
| :--- | :--- | :--- |
| **Unification Layer** | **MergerFS 2.40+** (`passthrough.io=rw`) at `/mnt/storage` | Leverages Linux 6.12+ `CONFIG_FUSE_PASSTHROUGH=y` for near-native NVMe/SATA I/O, preserves POSIX hardlinks & atomic `rename()`, exports cleanly over NFS/SMB, and requires **zero destructive reformatting** of existing pools. |
| **Branch Subfolder Isolation** | Merge `/mnt/<tier>/storage` (never raw mount roots) | Instant `O(1)` directory staging on each pool; physically isolates Docker volumes, VM disks, `.beeshome`, and `.critical-replica` outside `/mnt/storage` so MergerFS and the mover never touch host/database state. |
| **Fault-Isolated Pools** | Independent per-tier Btrfs filesystems | Prevents USB bus resets (`usb-ssd`), iSCSI network blips (`nas-iscsi`), or WAN outages (`JuiceFS`) from faulting faster tiers, and keeps deduplicated extents strictly inside their own speed tier. |
| **Boot-Safe Dynamic Union** | Mount core flash tiers first; attach optional tiers via xattr | `/etc/fstab` mounts `/mnt/storage` with required internal flash tiers (`nvme-hot` + `sata-ssd`); `g33k-mergerfs-sync.service` dynamically attaches optional USB, iSCSI, and JuiceFS branches when ready (and omits any offline optional tier safely). |
| **Hybrid Heat Engine (`3C`)** | Stateless `relatime,lazytime` baseline + `fanotify` (`FAN_CLOSE_NOWRITE`) | Waterfall demotions work even without a daemon; `heatd` filters out background scanners (`beesd`, `ffprobe`, `mediainfo`, `rsync`, `tdarr` cgroups) so only genuine user/application reads build EWMA heat scores and trigger Cold → Warm/Hot promotions. |
| **Sliding Season Pre-Staging** | Cursor-aware folder lookahead (`prestage_lookahead_count`) | Watching episodes in a cold `Season XX/` folder automatically promotes the next `N` unread episodes after your watch cursor to SSD — leaving already-watched episodes on cold storage and pulling zero extra files if you pause watching. |
| **Safe Deduplication** | Flash-only `beesd` (`>5%` unallocated gate) + BLAKE3 index | `bees-guard` automatically stops `beesd` if Btrfs unallocated space drops below `min_unallocated_pct`, or below `min_unallocated_bytes` or onto fewer devices than the metadata profile needs (preventing metadata `ENOSPC`), pauses `beesd` during mover runs, and uses BLAKE3 verification to clean cross-tier shadow duplicates. |

---

## 2. Reference 5-Tier Topology (`nas01`)

| Rank | Tier ID | Mountpoint | Backing Storage | MergerFS Mode | Role |
| ---: | :--- | :--- | :--- | :--- | :--- |
| **0** | `nvme-hot` | `/mnt/nvme-hot` | PCIe NVMe Btrfs (`RAID1`) | `RW` *(Required)* | Primary ingest landing zone, hot active files, and host state DB (outside `/storage`). |
| **1** | `sata-ssd` | `/mnt/sata-ssd` | Internal SATA SSD Btrfs | `RW` *(Required)* | Warm media, promoted series episodes, small random-I/O libraries (`ebooks/`, `<64 MiB` sidecars/artwork). |
| **2** | `usb-ssd` | `/mnt/usb-ssd` | External USB 3.2 SSD Btrfs | `RW` *(Optional)* | Secondary flash capacity tier; `.beeshome` hash table stored on NVMe NOCOW subvolume. |
| **3** | `nas-iscsi` | `/mnt/nas-iscsi` | iSCSI / SAS Rotational HDD Btrfs | `RW` *(Optional)* | Bulk local cold storage for aged large files (`beesd` disabled on spinning rust). |
| **4** | `s3-archive` | `/mnt/juicefs/s3-archive` | Encrypted JuiceFS (S3 + Postgres) | `NC` *(Optional)* | Deep cloud archive; apps read/rename/delete transparently while new files only arrive via sequential `g33k-storage run` demotions. `min_file_size: 4MiB` keeps files smaller than one S3 block off it. |
| **4** | `s3-legacy-ro` | `/mnt/juicefs/s3-legacy` | Legacy JuiceFS S3 Bucket | `RO` *(Optional)* | Zero-egress read-only union of pre-existing cloud archives without WAN re-upload. |

---

## 3. Directory & Workload Placement Strategy

### Kept Outside `/mnt/storage` (Directly on `/mnt/nvme-hot`)
- Container configs & SQLite/PostgreSQL/Redis databases (`/mnt/nvme-hot/docker/*` — databases should never run over FUSE union mounts)
- VM images (`/mnt/nvme-hot/libvirt`)
- `g33k-storage` SQLite state DB (`/mnt/nvme-hot/.g33k-storage/state.db`)
- USB tier `beesd` hash table (`/mnt/nvme-hot/.beeshome-usb-ssd`, `chattr +C`)
- Root-only (`0700`) critical config & encryption-key mirror (`<tier>/.critical-replica/`, maintained across all healthy local Btrfs pools by `g33k-storage sync-critical`)
- RAM `tmpfs` transcode scratch (`/mnt/transcode-ram`)

### Unified Under `/mnt/storage` (Backed by `/mnt/<tier>/storage/...`)
| Path Prefix | Rule / Tier Range | Behavior |
| :--- | :--- | :--- |
| `ebooks/`, `audiobooks/metadata/` | `0..1` (`nvme-hot` .. `sata-ssd`) | Pinned to fast internal flash for instant browsing and metadata lookups. |
| `photos/catalog-cache/` | `0..1` (`nvme-hot` .. `sata-ssd`) | High-IOPS thumbnail/catalog cache pinned to internal flash. |
| `photos/**.{mp4,mkv,mov,webm,...}` | `0..4` (`nvme-hot` .. `s3-archive`) | Large camera/drone video clips allowed to age down to S3 archive after 180d idle. |
| `photos/**` *(all other files)* | `0..3` (`nvme-hot` .. `nas-iscsi`) | Photo originals & RAW/XMP sidecars kept on local Btrfs pools (`0..3`), never S3. |
| `*.{nfo,srt,ass,jpg,png,epub,cbz}` (`<=64 MiB`) | `0..1` (`nvme-hot` .. `sata-ssd`) | Media posters, subtitles, and NFO sidecars stay on flash so library scans never spin up HDDs or hit S3. |
| `downloads/` | `0..2` (`nvme-hot` .. `usb-ssd`) | Active downloads stay on flash tiers. |
| `backups/` | `2..4` (`usb-ssd` .. `s3-archive`) | Policy-aligned off hot NVMe/SATA SSD tiers onto cold local/S3 tiers. |
| `media/movies/`, `media/tv/` *(default)* | `0..4` (`nvme-hot` .. `s3-archive`) | Full lifecycle waterfall (`7d → 30d → 90d → 180d`), with automatic heat promotion & season pre-staging on playback. |

---

## 4. Safety Invariants

1. **Mountpoint Device Verification (`require_mount_point: true`):** Verifies `st_dev != parent st_dev` before inspecting, moving, or syncing `.critical-replica` so an unmounted `/mnt/*` directory can never fill the OS root filesystem.
2. **Degraded Read-Only Routing & Hot Rescue:** If a Btrfs pool flips read-only in the kernel, the planner automatically routes waterfall demotions *around* the degraded tier and still rescues hot files *up* to healthy flash without attempting source `unlink()`.
3. **Hardlink-Group Preservation:** Multi-link inodes inside `storage/` (e.g., torrent seeding + media library hardlinks) are detected by `(st_dev, st_ino)` and moved atomically as a single inode group, recreating hardlinks on the destination tier.
4. **Open-File & BLAKE3 Verification:** Files currently held open in `/proc/*/fd` or matching partial-download extensions (`.part`, `.!qb`, `.tmp`, `.aria2`, `.crdownload`) are skipped; every moved file is written to a hidden temporary file, `fsync`ed, BLAKE3-verified against the source stream, and atomically renamed into place before unlinking the source.
