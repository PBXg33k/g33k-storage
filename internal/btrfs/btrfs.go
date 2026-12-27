package btrfs

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/dustin/go-humanize"
	"golang.org/x/sys/unix"
)

// ErrNotMountPoint indicates a tier directory shares its st_dev with its parent directory
// (i.e. nothing is mounted on top of the underlying rootfs mountpoint directory).
var ErrNotMountPoint = errors.New("not an active mountpoint")

type Usage struct {
	TotalBytes       uint64
	UsedBytes        uint64
	FreeBytes        uint64
	AllocatedBytes   uint64
	UnallocatedBytes uint64
	SlackBytes       uint64
	HasBtrfsDetail   bool
	KernelReadOnly   bool
	// DetailTimedOut means `btrfs filesystem usage` did not finish within the detail limit, so only the statfs
	// figures are set (HasBtrfsDetail is false).
	DetailTimedOut bool
	// MetadataProfile is the metadata block group profile (e.g. "RAID1C3", "DUP"), "" when unknown.
	MetadataProfile string
	// DeviceUnallocated maps each device path to its unallocated bytes. btrfs-progs prints it only when run as
	// root; nil otherwise.
	DeviceUnallocated map[string]uint64
}

// MetadataChunkBytes is how much unallocated space a device needs to take a stripe of a new metadata chunk.
// Btrfs allocates 1 GiB metadata chunks on file systems over 50 GiB; keeping this much per device is conservative.
const MetadataChunkBytes = 1 << 30

// MetadataDevicesNeeded is how many distinct devices a new metadata chunk of profile needs (its copies or minimum
// stripes). Unknown profiles count as 1.
func MetadataDevicesNeeded(profile string) int {
	switch strings.ToUpper(profile) {
	case "RAID1", "RAID10", "RAID5":
		return 2
	case "RAID1C3", "RAID6":
		return 3
	case "RAID1C4":
		return 4
	default: // single, DUP, RAID0
		return 1
	}
}

// DevicesWithUnallocated counts devices with at least min bytes unallocated (0 when per-device data is missing).
func (u Usage) DevicesWithUnallocated(min uint64) int {
	n := 0
	for _, v := range u.DeviceUnallocated {
		if v >= min {
			n++
		}
	}
	return n
}

// UnallocatedShortfall says why unallocated space is below the configured floor, or returns "" when it is not.
// With minBytes > 0 the absolute floor replaces minPct, and when per-device data is known at least
// MetadataDevicesNeeded(profile) devices must each have MetadataChunkBytes unallocated, or the file system cannot
// add a metadata chunk however large the total is. Without Btrfs detail it never reports a shortfall.
func (u Usage) UnallocatedShortfall(minPct float64, minBytes uint64) string {
	if !u.HasBtrfsDetail {
		return ""
	}
	if minBytes == 0 {
		if u.UnallocatedPct() < minPct {
			return fmt.Sprintf("unallocated %.2f%% (%s) < min %.2f%%", u.UnallocatedPct(), humanize.IBytes(u.UnallocatedBytes), minPct)
		}
		return ""
	}
	if u.UnallocatedBytes < minBytes {
		return fmt.Sprintf("unallocated %s < min %s", humanize.IBytes(u.UnallocatedBytes), humanize.IBytes(minBytes))
	}
	if u.DeviceUnallocated != nil {
		need := MetadataDevicesNeeded(u.MetadataProfile)
		if have := u.DevicesWithUnallocated(MetadataChunkBytes); have < need {
			return fmt.Sprintf("only %d device(s) with >= 1 GiB unallocated, %s metadata needs %d (total %s)",
				have, u.MetadataProfile, need, humanize.IBytes(u.UnallocatedBytes))
		}
	}
	return ""
}

func (u Usage) UsedPct() float64 {
	if u.TotalBytes == 0 {
		return 0
	}
	return (float64(u.UsedBytes) / float64(u.TotalBytes)) * 100.0
}

func (u Usage) UnallocatedPct() float64 {
	if u.TotalBytes == 0 {
		return 0
	}
	return (float64(u.UnallocatedBytes) / float64(u.TotalBytes)) * 100.0
}

// IsMountPoint reports whether path is on a different kernel block/filesystem device than its parent directory.
func IsMountPoint(path string) (bool, error) {
	clean := filepath.Clean(path)
	var st unix.Stat_t
	if err := unix.Stat(clean, &st); err != nil {
		return false, err
	}
	if clean == "/" {
		return true, nil
	}
	parent := filepath.Dir(clean)
	var parentSt unix.Stat_t
	if err := unix.Stat(parent, &parentSt); err != nil {
		return false, err
	}
	return st.Dev != parentSt.Dev, nil
}

// VerifyMountPoint returns nil if path is an active mountpoint, or an error wrapping ErrNotMountPoint if unmounted.
func VerifyMountPoint(path string) error {
	mounted, err := IsMountPoint(path)
	if err != nil {
		return fmt.Errorf("stat mountpoint %s: %w", path, err)
	}
	if !mounted {
		return fmt.Errorf("%s: %w", path, ErrNotMountPoint)
	}
	return nil
}

// InspectMount queries Statfs and (for btrfs mounts) `btrfs filesystem usage -b` when available.
func InspectMount(mountPoint string, fsType string) (Usage, error) {
	return InspectTierMount(mountPoint, fsType, false)
}

// InspectTierMount is like InspectMount, additionally enforcing that mountPoint is a distinct
// mounted filesystem when requireMountPoint is true (preventing an unmounted /mnt/* directory
// on a Btrfs rootfs from impersonating the tier).
func InspectTierMount(mountPoint string, fsType string, requireMountPoint bool) (Usage, error) {
	return InspectTierMountWithin(mountPoint, fsType, requireMountPoint, 0)
}

// InspectTierMountWithin is like InspectTierMount, but gives up on the Btrfs detail after detailTimeout (0: no
// limit) and returns the statfs figures with DetailTimedOut set. On a busy device the detail can take much longer
// than statfs: it reads the chunk tree, which may not be cached.
func InspectTierMountWithin(mountPoint string, fsType string, requireMountPoint bool, detailTimeout time.Duration) (Usage, error) {
	if requireMountPoint {
		if err := VerifyMountPoint(mountPoint); err != nil {
			return Usage{}, err
		}
	}

	var st unix.Statfs_t
	if err := unix.Statfs(mountPoint, &st); err != nil {
		return Usage{}, fmt.Errorf("statfs %s: %w", mountPoint, err)
	}
	bsize := uint64(st.Bsize)
	total := st.Blocks * bsize
	free := st.Bavail * bsize
	used := uint64(0)
	if total > st.Bfree*bsize {
		used = total - (st.Bfree * bsize)
	}

	u := Usage{
		TotalBytes:     total,
		UsedBytes:      used,
		FreeBytes:      free,
		KernelReadOnly: (st.Flags & unix.ST_RDONLY) != 0,
	}

	if fsType != "btrfs" {
		return u, nil
	}

	out, err := runDetail(detailTimeout, "btrfs", "filesystem", "usage", "-b", mountPoint)
	if errors.Is(err, errDetailTimeout) {
		u.DetailTimedOut = true
		return u, nil
	}
	if err != nil {
		return u, nil
	}

	parseUsage(&u, out)
	return u, nil
}

var errDetailTimeout = errors.New("btrfs detail timed out")

// runDetail runs a command and returns its standard output, or errDetailTimeout after timeout (0: no limit). On
// timeout the process is killed, but runDetail does not wait for it: a process blocked in the kernel only exits
// once its I/O returns, and it is reaped in the background then.
func runDetail(timeout time.Duration, name string, args ...string) ([]byte, error) {
	cmd := exec.Command(name, args...)
	if timeout <= 0 {
		return cmd.Output()
	}
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-done:
		return stdout.Bytes(), err
	case <-timer.C:
		_ = cmd.Process.Kill()
		return nil, errDetailTimeout
	}
}

// parseUsage fills u from the output of `btrfs filesystem usage -b`.
func parseUsage(u *Usage, out []byte) {
	section := "Overall"
	scanner := bufio.NewScanner(bytes.NewReader(out))
	for scanner.Scan() {
		raw := scanner.Text()
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}
		if raw == line && strings.HasSuffix(strings.Fields(line)[0], ":") {
			// Section header at column 0: "Overall:", "Data,single: Size:…", "Metadata,RAID1C3: Size:…", "Unallocated:".
			section = strings.TrimSuffix(strings.Fields(line)[0], ":")
			if kind, profile, ok := strings.Cut(section, ","); ok && strings.Contains(kind, "Metadata") {
				if u.MetadataProfile == "" || MetadataDevicesNeeded(profile) > MetadataDevicesNeeded(u.MetadataProfile) {
					u.MetadataProfile = profile
				}
			}
			continue
		}
		if section == "Unallocated" {
			if f := strings.Fields(line); len(f) == 2 {
				if v, err := strconv.ParseUint(f[1], 10, 64); err == nil {
					if u.DeviceUnallocated == nil {
						u.DeviceUnallocated = map[string]uint64{}
					}
					u.DeviceUnallocated[f[0]] = v
				}
			}
			continue
		}
		if section != "Overall" {
			continue
		}
		switch {
		case strings.HasPrefix(line, "Device size:"):
			if v, ok := parseTrailingUint(line); ok && v > 0 {
				u.TotalBytes = v
				u.HasBtrfsDetail = true
			}
		case strings.HasPrefix(line, "Device allocated:"):
			if v, ok := parseTrailingUint(line); ok {
				u.AllocatedBytes = v
				u.HasBtrfsDetail = true
			}
		case strings.HasPrefix(line, "Device unallocated:"):
			if v, ok := parseTrailingUint(line); ok {
				u.UnallocatedBytes = v
				u.HasBtrfsDetail = true
			}
		case strings.HasPrefix(line, "Device slack:"):
			// When invoked without root, btrfs-progs cannot query raw block size via BLKGETSIZE64
			// and underflows unsigned u64 (~16 EiB). Ignore impossible underflow values (> 1 PiB).
			if v, ok := parseTrailingUint(line); ok && v < (1<<50) {
				u.SlackBytes = v
			}
		case strings.HasPrefix(line, "Used:"):
			if v, ok := parseTrailingUint(line); ok && v > 0 {
				u.UsedBytes = v
			}
		case strings.HasPrefix(line, "Free (estimated):"):
			fields := strings.Fields(line)
			if len(fields) >= 3 {
				if v, err := strconv.ParseUint(fields[2], 10, 64); err == nil {
					u.FreeBytes = v
				}
			}
		}
	}
}

func parseTrailingUint(line string) (uint64, bool) {
	fields := strings.Fields(line)
	if len(fields) == 0 {
		return 0, false
	}
	v, err := strconv.ParseUint(fields[len(fields)-1], 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

// DedupeSameExtents submits FIDEDUPERANGE ioctl in 16 MiB chunks between two identical files on the same Btrfs pool.
func DedupeSameExtents(srcPath, dstPath string, size int64) (uint64, error) {
	if size <= 0 {
		return 0, nil
	}
	srcFile, err := os.Open(srcPath)
	if err != nil {
		return 0, err
	}
	defer srcFile.Close()

	dstFile, err := os.OpenFile(dstPath, os.O_RDWR, 0)
	if err != nil {
		return 0, err
	}
	defer dstFile.Close()

	const maxChunk = 16 * 1024 * 1024 // Linux FIDEDUPERANGE max per call
	var totalDeduped uint64
	for offset := uint64(0); offset < uint64(size); {
		rem := uint64(size) - offset
		if rem > maxChunk {
			rem = maxChunk
		}
		arg := &unix.FileDedupeRange{
			Src_offset: offset,
			Src_length: rem,
			Info: []unix.FileDedupeRangeInfo{
				{
					Dest_fd:     int64(dstFile.Fd()),
					Dest_offset: offset,
				},
			},
		}
		if err := unix.IoctlFileDedupeRange(int(srcFile.Fd()), arg); err != nil {
			return totalDeduped, fmt.Errorf("FIDEDUPERANGE at offset %d: %w", offset, err)
		}
		info := arg.Info[0]
		if info.Status < 0 {
			return totalDeduped, fmt.Errorf("FIDEDUPERANGE status %d (bytes_deduped=%d)", info.Status, info.Bytes_deduped)
		}
		totalDeduped += info.Bytes_deduped
		if info.Bytes_deduped == 0 {
			offset += rem
		} else {
			offset += info.Bytes_deduped
		}
	}
	return totalDeduped, nil
}
