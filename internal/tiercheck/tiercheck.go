// Package tiercheck decides whether a tier can be used without risking a hang.
//
// A local tier is usable when it is mounted. A network tier (fs_type nfs) is also probed: on a hard NFS mount every
// access to an unreachable server blocks until the server is back, so the probe runs in a child process that is
// killed after the tier's probe_timeout. This process never touches the mount itself until a probe has answered.
package tiercheck

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
	"golang.org/x/sys/unix"
)

// ErrUnresponsive means a network tier is mounted but did not answer within its probe timeout.
var ErrUnresponsive = errors.New("not responding")

// childEnv makes a process run the probe instead of its normal work (see RunChildIfRequested).
const childEnv = "G33K_STORAGE_TIERCHECK_CHILD"

// How long a successful probe of a network tier is trusted. The mover checks both tiers before every move, and a
// run can move thousands of small files.
const okTTL = 30 * time.Second

var (
	mountInfoPath = "/proc/self/mountinfo"

	cacheMu sync.Mutex
	okUntil = map[string]time.Time{} // network tier mount point -> end of trust
)

// Verify returns nil if tier t can be used now. Tiers with require_mount_point must be mounted (the error wraps
// btrfs.ErrNotMountPoint otherwise). A network tier must also answer a probe within its probe_timeout (the error
// wraps ErrUnresponsive otherwise). Verify does not block longer than that timeout.
func Verify(t config.TierConfig) error {
	if !t.IsNetwork() {
		if t.RequiresMountPoint() {
			return btrfs.VerifyMountPoint(t.MountPoint)
		}
		return nil
	}
	if t.RequiresMountPoint() {
		// Read the mount table: stat(2) on the mount point would itself hang.
		fsType, err := mountedFSType(t.MountPoint)
		if err != nil {
			return fmt.Errorf("read mount table: %w", err)
		}
		if fsType == "" {
			return fmt.Errorf("%s: %w", t.MountPoint, btrfs.ErrNotMountPoint)
		}
		if !strings.HasPrefix(fsType, "nfs") {
			return fmt.Errorf("%s is mounted as %s, expected nfs", t.MountPoint, fsType)
		}
	}
	cacheMu.Lock()
	trusted := time.Now().Before(okUntil[t.MountPoint])
	cacheMu.Unlock()
	if trusted {
		return nil
	}
	if err := Probe(t); err != nil {
		Forget(t)
		return err
	}
	cacheMu.Lock()
	okUntil[t.MountPoint] = time.Now().Add(okTTL)
	cacheMu.Unlock()
	return nil
}

// Forget drops a cached successful probe, so the next Verify probes again.
func Forget(t config.TierConfig) {
	cacheMu.Lock()
	delete(okUntil, t.MountPoint)
	cacheMu.Unlock()
}

// Probe runs statfs on the mount point and lists the storage root in a child process, and reports ErrUnresponsive
// if that does not finish within the tier's probe timeout. Kept separate from Verify for the mergerfs watchdog, which
// must not trust a cached answer.
func Probe(t config.TierConfig) error {
	return probe(t.MountPoint, t.StorageRoot, t.ProbeTimeoutParsed())
}

func probe(mountPoint, storageRoot string, timeout time.Duration) error {
	exe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("find own executable for probe: %w", err)
	}
	cmd := exec.Command(exe, mountPoint, storageRoot)
	cmd.Env = append(os.Environ(), childEnv+"=1")
	cmd.Dir = "/"
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start probe: %w", err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-done:
		if err != nil {
			msg := strings.TrimSpace(stderr.String())
			if msg == "" {
				msg = err.Error()
			}
			return fmt.Errorf("probe %s: %s", mountPoint, msg)
		}
		return nil
	case <-timer.C:
		// NFS waits are killable, so SIGKILL ends the child even while it waits on the server. The goroutine above
		// reaps it whenever that happens.
		_ = cmd.Process.Kill()
		return fmt.Errorf("%s did not answer within %s: %w", mountPoint, timeout, ErrUnresponsive)
	}
}

// RunChildIfRequested runs the probe and exits when this process was started as a probe child. Call it first thing
// in main (and in TestMain of tests that probe).
func RunChildIfRequested() {
	if os.Getenv(childEnv) != "1" {
		return
	}
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "tiercheck child: expected <mount point> <storage root>")
		os.Exit(2)
	}
	if err := runChild(os.Args[1], os.Args[2]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(0)
}

func runChild(mountPoint, storageRoot string) error {
	var st unix.Statfs_t
	if err := unix.Statfs(mountPoint, &st); err != nil {
		return fmt.Errorf("statfs %s: %w", mountPoint, err)
	}
	// Listing goes to the server even when attributes are cached.
	f, err := os.Open(storageRoot)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Readdirnames(1); err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("list %s: %w", storageRoot, err)
	}
	return nil
}

// mountedFSType returns the file system type mounted at path, or "" if nothing is mounted there.
func mountedFSType(path string) (string, error) {
	f, err := os.Open(mountInfoPath)
	if err != nil {
		return "", err
	}
	defer f.Close()
	return parseMountInfo(f, filepath.Clean(path))
}

// parseMountInfo scans proc(5) mountinfo lines. The last match wins, as a later mount hides earlier ones.
func parseMountInfo(r io.Reader, path string) (string, error) {
	fsType := ""
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 10 || unescapeMountField(fields[4]) != path {
			continue
		}
		for i := 6; i < len(fields)-1; i++ {
			if fields[i] == "-" {
				fsType = fields[i+1]
				break
			}
		}
	}
	return fsType, sc.Err()
}

// unescapeMountField decodes the octal escapes (\040 for a space) the kernel uses in mountinfo paths.
func unescapeMountField(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			if v, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(v))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}
