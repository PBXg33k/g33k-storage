package audit

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
	"golang.org/x/sys/unix"
	"lukechampine.com/blake3"
)

type CopyInfo struct {
	TierID   string    `json:"tier_id"`
	TierRank int       `json:"tier_rank"`
	FSType   string    `json:"fs_type"`
	AbsPath  string    `json:"abs_path"`
	Size     int64     `json:"size"`
	ModTime  time.Time `json:"mod_time"`
	Blake3   string    `json:"blake3,omitempty"`
}

type CollisionKind string

const (
	CollisionIdenticalHash CollisionKind = "IDENTICAL_BLAKE3"
	CollisionSameSize      CollisionKind = "SAME_SIZE"
	CollisionDiffContent   CollisionKind = "CONFLICT_DIFF_BLAKE3"
	CollisionDiffSize      CollisionKind = "CONFLICT_DIFF_SIZE"
)

type Collision struct {
	RelPath         string        `json:"rel_path"`
	Kind            CollisionKind `json:"kind"`
	Copies          []CopyInfo    `json:"copies"`
	ReclaimableByte uint64        `json:"reclaimable_bytes"`
}

type Report struct {
	TotalFilesScanned int         `json:"total_files_scanned"`
	TotalCollisions   int         `json:"total_collisions"`
	SameSizeCount     int         `json:"same_size_count"`
	DiffContentCount  int         `json:"diff_content_count"`
	ReclaimableBytes  uint64      `json:"reclaimable_bytes"`
	ByDirectoryTop    map[string]int `json:"by_directory_top"`
	Collisions        []Collision `json:"collisions"`
}

type Options struct {
	PreStage  bool // Also scan pre-cutover top-level directories on each mountpoint
	HashLocal bool // Compute BLAKE3 when all colliding copies live on local non-juicefs tiers
	HashAll   bool // Compute BLAKE3 on all colliding same-size copies (including juicefs)
}

type rootMapping struct {
	srcDir    string
	relPrefix string
}

func ScanCollisions(ctx context.Context, cfg *config.Config, opts Options) (*Report, error) {
	type tierResult struct {
		files []struct {
			rel  string
			copy CopyInfo
		}
	}

	results := make([]tierResult, len(cfg.Tiers))
	counts := make([]atomic.Int64, len(cfg.Tiers))
	var totalCounter atomic.Int64
	var wg sync.WaitGroup

	doneProgress := make(chan struct{})
	go func() {
		ticker := time.NewTicker(3 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-doneProgress:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				var parts []string
				for i, t := range cfg.Tiers {
					if c := counts[i].Load(); c > 0 {
						parts = append(parts, fmt.Sprintf("%s=%d", t.ID, c))
					}
				}
				fmt.Fprintf(os.Stderr, "[audit] scanned %d files (%s)...\n",
					totalCounter.Load(), strings.Join(parts, ", "))
			}
		}
	}()

	for idx, tier := range cfg.Tiers {
		wg.Add(1)
		go func(i int, t config.TierConfig) {
			defer wg.Done()
			if t.RequiresMountPoint() {
				if err := btrfs.VerifyMountPoint(t.MountPoint); err != nil {
					fmt.Fprintf(os.Stderr, "[audit] skipping unmounted tier %s (%s): %v\n", t.ID, t.MountPoint, err)
					return
				}
			}
			mappings := buildMappings(t, opts.PreStage)
			var collected []struct {
				rel  string
				copy CopyInfo
			}
			for _, m := range mappings {
				if _, err := os.Stat(m.srcDir); err != nil {
					continue
				}
				_ = filepath.WalkDir(m.srcDir, func(path string, d fs.DirEntry, err error) error {
					if err != nil {
						return nil
					}
					select {
					case <-ctx.Done():
						return ctx.Err()
					default:
					}
					name := d.Name()
					if d.IsDir() {
						if name == ".beeshome" || name == ".trash" || strings.HasPrefix(name, ".Trash-") {
							return filepath.SkipDir
						}
						return nil
					}
					if !d.Type().IsRegular() || strings.HasPrefix(name, ".") {
						return nil
					}
					info, err := d.Info()
					if err != nil {
						return nil
					}
					sub, err := filepath.Rel(m.srcDir, path)
					if err != nil {
						return nil
					}
					rel := filepath.ToSlash(sub)
					if m.relPrefix != "" {
						rel = m.relPrefix + "/" + rel
					}
					counts[i].Add(1)
					totalCounter.Add(1)
					collected = append(collected, struct {
						rel  string
						copy CopyInfo
					}{
						rel: rel,
						copy: CopyInfo{
							TierID:   t.ID,
							TierRank: t.Rank,
							FSType:   t.FSType,
							AbsPath:  path,
							Size:     info.Size(),
							ModTime:  info.ModTime(),
						},
					})
					return nil
				})
			}
			results[i] = tierResult{files: collected}
		}(idx, tier)
	}
	wg.Wait()
	close(doneProgress)
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	byRel := make(map[string][]CopyInfo, 4096)
	totalScanned := 0
	for _, r := range results {
		totalScanned += len(r.files)
		for _, f := range r.files {
			byRel[f.rel] = append(byRel[f.rel], f.copy)
		}
	}

	rep := &Report{
		TotalFilesScanned: totalScanned,
		ByDirectoryTop:    make(map[string]int),
	}

	buf := make([]byte, 4*1024*1024)
	for rel, copies := range byRel {
		if len(copies) < 2 {
			continue
		}
		// Deduplicate in case both pre-stage and staged pointed to the exact same AbsPath
		uniq := dedupAbsPaths(copies)
		if len(uniq) < 2 {
			continue
		}
		sort.Slice(uniq, func(i, j int) bool {
			if uniq[i].TierRank != uniq[j].TierRank {
				return uniq[i].TierRank < uniq[j].TierRank
			}
			return uniq[i].TierID < uniq[j].TierID
		})

		allSameSize := true
		allLocal := true
		firstSize := uniq[0].Size
		for _, c := range uniq {
			if c.Size != firstSize {
				allSameSize = false
			}
			if c.FSType == "juicefs" {
				allLocal = false
			}
		}

		kind := CollisionDiffSize
		var reclaim uint64

		if allSameSize {
			kind = CollisionSameSize
			shouldHash := opts.HashAll || (opts.HashLocal && allLocal)
			if shouldHash && firstSize > 0 {
				allHashed := true
				firstHash := ""
				sameHash := true
				for i := range uniq {
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					default:
					}
					sum, err := hashFile(uniq[i].AbsPath, buf)
					if err != nil {
						allHashed = false
						break
					}
					uniq[i].Blake3 = sum
					if i == 0 {
						firstHash = sum
					} else if sum != firstHash {
						sameHash = false
					}
				}
				if allHashed {
					if sameHash {
						kind = CollisionIdenticalHash
					} else {
						kind = CollisionDiffContent
					}
				}
			}
		}

		if kind == CollisionIdenticalHash || kind == CollisionSameSize {
			rep.SameSizeCount++
			for _, c := range uniq[1:] {
				reclaim += uint64(c.Size)
			}
			rep.ReclaimableBytes += reclaim
		} else {
			rep.DiffContentCount++
		}

		topDir := strings.SplitN(rel, "/", 2)[0]
		rep.ByDirectoryTop[topDir]++
		rep.Collisions = append(rep.Collisions, Collision{
			RelPath:         rel,
			Kind:            kind,
			Copies:          uniq,
			ReclaimableByte: reclaim,
		})
	}

	// Sort conflicts first, then largest collisions first
	sort.Slice(rep.Collisions, func(i, j int) bool {
		ci, cj := rep.Collisions[i], rep.Collisions[j]
		isConflictI := ci.Kind == CollisionDiffSize || ci.Kind == CollisionDiffContent
		isConflictJ := cj.Kind == CollisionDiffSize || cj.Kind == CollisionDiffContent
		if isConflictI != isConflictJ {
			return isConflictI
		}
		if ci.Copies[0].Size != cj.Copies[0].Size {
			return ci.Copies[0].Size > cj.Copies[0].Size
		}
		return ci.RelPath < cj.RelPath
	})
	rep.TotalCollisions = len(rep.Collisions)
	return rep, nil
}

func buildMappings(t config.TierConfig, preStage bool) []rootMapping {
	mappings := []rootMapping{
		{srcDir: t.StorageRoot, relPrefix: ""},
	}
	if !preStage {
		return mappings
	}

	mp := t.MountPoint
	if len(t.PrestageMappings) > 0 {
		for _, m := range t.PrestageMappings {
			prefix := m.TargetPrefix
			if prefix == "" {
				prefix = m.SourceSubdir
			}
			mappings = append(mappings, rootMapping{
				srcDir:    filepath.Join(mp, filepath.FromSlash(m.SourceSubdir)),
				relPrefix: prefix,
			})
		}
		return mappings
	}

	// Generic pre-stage auto-discovery: inspect non-hidden top-level directories on the tier mountpoint
	// outside StorageRoot and standard host/system state directories.
	storageRel, relErr := filepath.Rel(mp, t.StorageRoot)
	entries, err := os.ReadDir(mp)
	if err != nil {
		return mappings
	}
	skipDirs := map[string]bool{
		"lost+found":          true,
		"docker":              true,
		"docker-data":         true,
		"docker-data-plugins": true,
		"libvirt":             true,
	}
	for _, ent := range entries {
		if !ent.IsDir() {
			continue
		}
		name := ent.Name()
		if strings.HasPrefix(name, ".") || skipDirs[name] {
			continue
		}
		if relErr == nil && name == storageRel {
			continue
		}
		mappings = append(mappings, rootMapping{
			srcDir:    filepath.Join(mp, name),
			relPrefix: name,
		})
	}
	return mappings
}

func dedupAbsPaths(in []CopyInfo) []CopyInfo {
	seen := make(map[string]bool, len(in))
	out := make([]CopyInfo, 0, len(in))
	for _, c := range in {
		if !seen[c.AbsPath] {
			seen[c.AbsPath] = true
			out = append(out, c)
		}
	}
	return out
}

func hashFile(path string, buf []byte) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := blake3.New(32, nil)
	if _, err := io.CopyBuffer(h, f, buf); err != nil {
		return "", err
	}
	_ = unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED)
	return hex.EncodeToString(h.Sum(nil)), nil
}
