package dedup

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"

	"github.com/dustin/go-humanize"
	"github.com/PBXg33k/g33k-storage/internal/btrfs"
	"github.com/PBXg33k/g33k-storage/internal/config"
	"github.com/PBXg33k/g33k-storage/internal/store"
	"github.com/PBXg33k/g33k-storage/internal/tiercheck"
	"golang.org/x/sys/unix"
	"lukechampine.com/blake3"
)

type fileEntry struct {
	TierID    string
	TierRank  int
	FSType    string
	ReadOnly  bool
	AbsPath   string
	RelPath   string
	Size      int64
	MtimeNs   int64
	Ino       uint64
	Blake3Hex string
}

type Report struct {
	CandidateFiles       int
	HashedFiles          int
	SameTierExtentSaved  uint64
	CrossTierDupGroups   int
	CrossTierDupBytes    uint64
	ShadowRemovedCount   int
	ShadowRemovedBytes   uint64
}

type Options struct {
	MinSize        int64
	CleanShadows   bool
	ShadowsOnly    bool
	IncludeJuiceFS bool
	DryRun         bool
}

// Run scans tiers for duplicate files, hashes candidates with BLAKE3, submits FIDEDUPERANGE on same-tier Btrfs
// duplicates (different inodes), and optionally removes verified shadowed copies on slower tiers.
func Run(ctx context.Context, cfg *config.Config, st *store.Store, minSize int64, cleanShadows bool, dryRun bool) (*Report, error) {
	return RunWithOptions(ctx, cfg, st, Options{
		MinSize:        minSize,
		CleanShadows:   cleanShadows,
		ShadowsOnly:    false,
		IncludeJuiceFS: cleanShadows,
		DryRun:         dryRun,
	})
}

func RunWithOptions(ctx context.Context, cfg *config.Config, st *store.Store, opts Options) (*Report, error) {
	minSize := opts.MinSize
	cleanShadows := opts.CleanShadows
	dryRun := opts.DryRun
	if minSize < 0 {
		minSize = 0
	}
	if minSize == 0 && !opts.ShadowsOnly {
		minSize = 64 * 1024 // 64 KiB minimum by default unless --shadows-only
	}
	bySize := make(map[int64][]fileEntry)
	byRelCandidate := make(map[string][]fileEntry)

	for _, t := range cfg.Tiers {
		if t.FSType == "juicefs" && !opts.IncludeJuiceFS {
			log.Printf("[dedup] skipping remote JuiceFS tier %s (pass --include-juicefs to scan S3 tiers)", t.ID)
			continue
		}
		if err := tiercheck.Verify(t); err != nil {
			log.Printf("[dedup] skipping unavailable tier %s (%s): %v", t.ID, t.MountPoint, err)
			continue
		}
		if _, err := os.Stat(t.StorageRoot); err != nil {
			continue
		}
		_ = filepath.WalkDir(t.StorageRoot, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			if d.IsDir() {
				name := d.Name()
				if name == ".beeshome" || name == ".trash" || strings.HasPrefix(name, ".Trash-") {
					return filepath.SkipDir
				}
				return nil
			}
			if !d.Type().IsRegular() || strings.HasPrefix(d.Name(), ".") {
				return nil
			}
			info, err := d.Info()
			if err != nil || info.Size() < minSize {
				return nil
			}
			sys, ok := info.Sys().(*syscall.Stat_t)
			if !ok {
				return nil
			}
			rel, err := filepath.Rel(t.StorageRoot, path)
			if err != nil {
				return nil
			}
			relSlash := filepath.ToSlash(rel)
			mtimeNs := sys.Mtim.Sec*1e9 + sys.Mtim.Nsec
			fe := fileEntry{
				TierID:   t.ID,
				TierRank: t.Rank,
				FSType:   t.FSType,
				ReadOnly: t.ReadOnly,
				AbsPath:  path,
				RelPath:  relSlash,
				Size:     info.Size(),
				MtimeNs:  mtimeNs,
				Ino:      sys.Ino,
			}
			if opts.ShadowsOnly {
				byRelCandidate[relSlash] = append(byRelCandidate[relSlash], fe)
			} else {
				bySize[info.Size()] = append(bySize[info.Size()], fe)
			}
			return nil
		})
	}

	if opts.ShadowsOnly {
		for _, rgroup := range byRelCandidate {
			if len(rgroup) < 2 {
				continue
			}
			// Group shadowed copies by byte size so only same-size shadowed copies are hashed
			tmpSize := make(map[int64][]fileEntry)
			for _, fe := range rgroup {
				tmpSize[fe.Size] = append(tmpSize[fe.Size], fe)
			}
			for sz, sgroup := range tmpSize {
				if len(sgroup) >= 2 {
					bySize[sz] = append(bySize[sz], sgroup...)
				}
			}
		}
	}

	rep := &Report{}
	buf := make([]byte, 4*1024*1024)
	byDigest := make(map[string][]fileEntry)

	for sz, group := range bySize {
		if len(group) < 2 {
			continue
		}
		rep.CandidateFiles += len(group)
		for i := range group {
			select {
			case <-ctx.Done():
				return rep, ctx.Err()
			default:
			}
			fe := &group[i]
			if st != nil {
				if cached, ok, err := st.LookupCachedHash(fe.TierID, fe.RelPath, fe.Size, fe.MtimeNs); err == nil && ok {
					fe.Blake3Hex = cached
				}
			}
			if fe.Blake3Hex == "" {
				sum, err := hashFileDontNeed(fe.AbsPath, buf)
				if err != nil {
					continue
				}
				fe.Blake3Hex = sum
				rep.HashedFiles++
				if st != nil {
					_ = st.UpsertHash(store.HashRecord{
						TierID:  fe.TierID,
						RelPath: fe.RelPath,
						Size:    fe.Size,
						MtimeNs: fe.MtimeNs,
						Blake3:  sum,
					})
				}
			}
			key := fmt.Sprintf("%d:%s", sz, fe.Blake3Hex)
			byDigest[key] = append(byDigest[key], *fe)
		}
	}

	for _, matches := range byDigest {
		if len(matches) < 2 {
			continue
		}
		sort.Slice(matches, func(i, j int) bool {
			if matches[i].TierRank != matches[j].TierRank {
				return matches[i].TierRank < matches[j].TierRank
			}
			return matches[i].RelPath < matches[j].RelPath
		})

		// 1) Same-tier Btrfs extent deduplication (FIDEDUPERANGE)
		byTier := make(map[string][]fileEntry)
		for _, m := range matches {
			byTier[m.TierID] = append(byTier[m.TierID], m)
		}
		for _, tgroup := range byTier {
			if len(tgroup) < 2 || tgroup[0].FSType != "btrfs" || tgroup[0].ReadOnly {
				continue
			}
			anchor := tgroup[0]
			for _, dup := range tgroup[1:] {
				if dup.Ino == anchor.Ino {
					continue // already hardlinked
				}
				if dryRun {
					log.Printf("[dedup] DRY-RUN FIDEDUPERANGE on %s (%s): %s -> %s",
						anchor.TierID, humanize.IBytes(uint64(anchor.Size)), anchor.RelPath, dup.RelPath)
					rep.SameTierExtentSaved += uint64(dup.Size)
					continue
				}
				saved, err := btrfs.DedupeSameExtents(anchor.AbsPath, dup.AbsPath, anchor.Size)
				if err != nil {
					log.Printf("[dedup] FIDEDUPERANGE note (%s -> %s): %v", anchor.RelPath, dup.RelPath, err)
				} else if saved > 0 {
					rep.SameTierExtentSaved += saved
					log.Printf("[dedup] FIDEDUPERANGE shared %s on %s: %s == %s",
						humanize.IBytes(saved), anchor.TierID, anchor.RelPath, dup.RelPath)
				}
			}
		}

		// 2) Cross-tier duplicate reporting & shadowed path cleanup (identical RelPath + identical BLAKE3 on >1 tier)
		if len(byTier) > 1 {
			rep.CrossTierDupGroups++
			rep.CrossTierDupBytes += uint64(matches[0].Size) * uint64(len(matches)-1)
		}

		byRelPath := make(map[string][]fileEntry)
		for _, m := range matches {
			byRelPath[m.RelPath] = append(byRelPath[m.RelPath], m)
		}
		for relPath, shadows := range byRelPath {
			if len(shadows) < 2 {
				continue
			}
			// Keep fastest tier copy (shadows[0], since sorted by TierRank asc), clean slower RW shadowed copies if requested
			keeper := shadows[0]
			for _, redundant := range shadows[1:] {
				if redundant.ReadOnly {
					log.Printf("[dedup] SHADOW (RO tier %s, kept %s): %s (%s)",
						redundant.TierID, keeper.TierID, relPath, humanize.IBytes(uint64(redundant.Size)))
					continue
				}
				if !cleanShadows {
					log.Printf("[dedup] SHADOW candidate (%s shadowed by %s): %s (%s) — pass --clean-shadows to remove",
						redundant.TierID, keeper.TierID, relPath, humanize.IBytes(uint64(redundant.Size)))
					continue
				}
				if dryRun {
					log.Printf("[dedup] DRY-RUN remove verified shadowed duplicate on %s (kept on %s): %s (%s)",
						redundant.TierID, keeper.TierID, relPath, humanize.IBytes(uint64(redundant.Size)))
					rep.ShadowRemovedCount++
					rep.ShadowRemovedBytes += uint64(redundant.Size)
					continue
				}
				// Cached digests may be stale or corrupt: never delete without rereading both copies.
				if err := verifyIdentical(keeper, redundant, buf); err != nil {
					log.Printf("[dedup] KEEPING %s on %s: %v", relPath, redundant.TierID, err)
					if st != nil {
						_ = st.DeleteHash(keeper.TierID, keeper.RelPath)
						_ = st.DeleteHash(redundant.TierID, redundant.RelPath)
					}
					continue
				}
				if err := os.Remove(redundant.AbsPath); err == nil {
					rep.ShadowRemovedCount++
					rep.ShadowRemovedBytes += uint64(redundant.Size)
					if st != nil {
						_ = st.DeleteHash(redundant.TierID, redundant.RelPath)
					}
					log.Printf("[dedup] REMOVED verified shadowed duplicate on %s (kept on %s): %s (%s)",
						redundant.TierID, keeper.TierID, relPath, humanize.IBytes(uint64(redundant.Size)))
				}
			}
		}
	}

	return rep, nil
}

func verifyIdentical(a, b fileEntry, buf []byte) error {
	if a.AbsPath == b.AbsPath {
		return fmt.Errorf("keeper and duplicate are the same path")
	}
	ha, err := hashFileDontNeed(a.AbsPath, buf)
	if err != nil {
		return fmt.Errorf("rehash keeper: %w", err)
	}
	hb, err := hashFileDontNeed(b.AbsPath, buf)
	if err != nil {
		return fmt.Errorf("rehash duplicate: %w", err)
	}
	if ha != hb {
		return fmt.Errorf("content differs (cached digest was wrong)")
	}
	return nil
}

func hashFileDontNeed(path string, buf []byte) (string, error) {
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
