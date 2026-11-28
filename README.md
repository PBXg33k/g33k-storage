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

- **Single Namespace, Fault-Isolated Tiers:** Merges `/mnt/<tier>/storage` across NVMe, SATA SSD, USB SSD, iSCSI/SAS HDD, and encrypted S3 JuiceFS (`NC` / `RO`) under `/mnt/storage` with Linux 6.12+ `passthrough.io=rw` near-native throughput.
- **Strict Policy & Waterfall Engine:** Top-to-bottom path/extension/size rules (`AND` across fields, `OR` within lists), watermark-driven aging (`Tier 0 → 1 → 2 → 3 → 4`), emergency `min_free_bytes` age bypass, and multi-path hardlink preservation.
- **Scanner-Proof `fanotify` Heat Daemon (`heatd`):** Tracks genuine file reads via `FAN_CLOSE_NOWRITE` while ignoring background scanners (`beesd`, `ffprobe`, `mediainfo`, `rsync`, `tdarr`), driving automatic Cold → Warm/Hot promotions and **cursor-aware TV season lookahead pre-staging**.
- **Btrfs & Deduplication Safety:** Gates `beesd` on Btrfs unallocated space (`>5%`) to prevent metadata `ENOSPC`, pauses `beesd` during mover runs, verifies moves end-to-end with **BLAKE3**, cleans cross-tier shadow duplicates, and routes around degraded read-only pools.
- **N-Way Critical Config Mirror (`sync-critical`):** Replicates small critical host configs and JuiceFS encryption keys (`0700`) across all healthy local Btrfs pools outside `/storage`.

---

## Build & Test

Compiles to a single static Linux `amd64` binary (`CGO_ENABLED=0`) with zero external runtime library dependencies:

```bash
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/g33k-storage ./cmd/g33k-storage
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
3. Install the systemd units from [configs/systemd/](configs/systemd/) and enable the read-heat collector and nightly mover timer:
   ```bash
   sudo systemctl enable --now g33k-heatd.service g33k-mover.timer
   ```

---

## CLI Reference

```bash
# 1. Strictly validate config.yaml schema, tiers, and rules (and test rule matching)
g33k-storage validate --config /etc/g33k-storage/config.yaml
g33k-storage match-rule --config /etc/g33k-storage/config.yaml --size 12MiB "photos/2026/IMG_001.jpg" "media/movies/Film/Film.mkv"

# 2. Inspect tier capacity, watermarks, Btrfs unallocated % & hidden resize slack
g33k-storage status --config /etc/g33k-storage/config.yaml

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

# 6. Generate boot-safe MergerFS fstab entry or live-sync mounted optional tiers
g33k-storage mergerfs fstab --config /etc/g33k-storage/config.yaml
sudo g33k-storage mergerfs sync --config /etc/g33k-storage/config.yaml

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
```

---

## License

Released under the [MIT License](LICENSE).
