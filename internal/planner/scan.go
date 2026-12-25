package planner

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"

	"github.com/PBXg33k/g33k-storage/internal/config"
)

// TempFilePrefix starts the name of the mover's in-flight copies (see mover). The planner never plans them; it
// lists them in TierSnapshot.TempFiles so the mover can remove stale ones without walking the tier again.
const TempFilePrefix = ".g33k-tmp-"

// TempFile is an in-flight mover copy found by the scan.
type TempFile struct {
	Path     string `json:"path"` // absolute
	MtimeSec int64  `json:"mtime_unix"`
}

// fileRec is what the walk keeps of one regular file, until the files are grouped by inode.
type fileRec struct {
	rel       string // slash-separated, relative to the storage root
	size      int64
	dev, ino  uint64
	nlink     uint64
	atS, atNs int64
	mtS, mtNs int64
	mode      uint32
	uid, gid  uint32
}

type scanResult struct {
	groups    []*InodeGroup
	fileCount int
	tempFiles []TempFile
}

// scanTierRoot walks t's storage root. Once ctx is cancelled it stops walking and returns what it found so far;
// the caller checks ctx and discards the result.
func scanTierRoot(
	ctx context.Context,
	cfg *config.Config,
	t config.TierConfig,
	fileHeat map[string]float64,
	dirHeat map[string]float64,
	clock idleClock,
	skipExt map[string]bool,
	nowUnix int64,
) ([]*InodeGroup, int) {
	r := scanTier(ctx, cfg, t, fileHeat, dirHeat, clock, skipExt, nowUnix)
	return r.groups, r.fileCount
}

// scanTier walks t's storage root with t.EffectiveWalkConcurrency() directories in flight and groups the files it
// finds by inode. The result does not depend on the concurrency: files are grouped in the order a sequential
// filepath.WalkDir visits them.
func scanTier(
	ctx context.Context,
	cfg *config.Config,
	t config.TierConfig,
	fileHeat map[string]float64,
	dirHeat map[string]float64,
	clock idleClock,
	skipExt map[string]bool,
	nowUnix int64,
) scanResult {
	if _, err := os.Stat(t.StorageRoot); err != nil {
		return scanResult{}
	}
	var recs []fileRec
	var temps []TempFile
	if n := t.EffectiveWalkConcurrency(); n > 1 {
		recs, temps = walkParallel(ctx, t.StorageRoot, skipExt, n)
		sort.Slice(recs, func(i, j int) bool { return walkOrderLess(recs[i].rel, recs[j].rel) })
		sort.Slice(temps, func(i, j int) bool { return temps[i].Path < temps[j].Path })
	} else {
		recs, temps = walkSequential(ctx, t.StorageRoot, skipExt)
	}
	if ctx.Err() != nil {
		return scanResult{}
	}
	return scanResult{
		groups:    groupByInode(cfg, t, recs, fileHeat, dirHeat, clock, nowUnix),
		fileCount: len(recs),
		tempFiles: temps,
	}
}

// skipWalkDir reports directories the scan never enters.
func skipWalkDir(name string) bool {
	return name == ".beeshome" || name == ".trash" || strings.HasPrefix(name, ".Trash-")
}

// entryKind classifies a non-directory entry: 0 skip, 1 a file to plan, 2 a mover temp file.
func entryKind(name string, typ fs.FileMode, skipExt map[string]bool) int {
	if !typ.IsRegular() {
		return 0
	}
	if strings.HasPrefix(name, TempFilePrefix) {
		return 2
	}
	if strings.HasPrefix(name, ".") || skipExt[strings.ToLower(filepath.Ext(name))] {
		return 0
	}
	return 1
}

// addEntry lstats a file entry and appends it to recs or temps.
func addEntry(root, path string, d fs.DirEntry, kind int, recs *[]fileRec, temps *[]TempFile) {
	info, err := d.Info()
	if err != nil {
		return
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return
	}
	if kind == 2 {
		*temps = append(*temps, TempFile{Path: path, MtimeSec: st.Mtim.Sec})
		return
	}
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return
	}
	*recs = append(*recs, fileRec{
		rel: filepath.ToSlash(rel), size: info.Size(),
		dev: st.Dev, ino: st.Ino, nlink: st.Nlink,
		atS: st.Atim.Sec, atNs: st.Atim.Nsec, mtS: st.Mtim.Sec, mtNs: st.Mtim.Nsec,
		mode: uint32(info.Mode().Perm()), uid: st.Uid, gid: st.Gid,
	})
}

func walkSequential(ctx context.Context, root string, skipExt map[string]bool) ([]fileRec, []TempFile) {
	var recs []fileRec
	var temps []TempFile
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		if err != nil {
			return nil
		}
		if d.IsDir() {
			if skipWalkDir(d.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		if k := entryKind(d.Name(), d.Type(), skipExt); k != 0 {
			addEntry(root, path, d, k, &recs, &temps)
		}
		return nil
	})
	return recs, temps
}

// walkParallel reads up to workers directories at once. Entry order is unspecified; the caller sorts.
func walkParallel(ctx context.Context, root string, skipExt map[string]bool, workers int) ([]fileRec, []TempFile) {
	var (
		mu      sync.Mutex
		cond    = sync.NewCond(&mu)
		queue   = []string{root}
		pending = 1 // directories queued or being read
		recs    []fileRec
		temps   []TempFile
	)
	// Wake the workers when ctx is cancelled, so they stop waiting for work.
	stop := context.AfterFunc(ctx, func() {
		mu.Lock()
		cond.Broadcast()
		mu.Unlock()
	})
	defer stop()

	readDir := func(dir string) (subdirs []string, r []fileRec, tf []TempFile) {
		f, err := os.Open(dir)
		if err != nil {
			return nil, nil, nil
		}
		entries, _ := f.ReadDir(-1) // keep what was read even on error, like filepath.WalkDir
		_ = f.Close()
		for _, d := range entries {
			if ctx.Err() != nil {
				return nil, nil, nil
			}
			path := filepath.Join(dir, d.Name())
			if d.IsDir() {
				if !skipWalkDir(d.Name()) {
					subdirs = append(subdirs, path)
				}
				continue
			}
			if k := entryKind(d.Name(), d.Type(), skipExt); k != 0 {
				addEntry(root, path, d, k, &r, &tf)
			}
		}
		return subdirs, r, tf
	}

	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				mu.Lock()
				for len(queue) == 0 && pending > 0 && ctx.Err() == nil {
					cond.Wait()
				}
				if len(queue) == 0 || ctx.Err() != nil {
					mu.Unlock()
					return
				}
				dir := queue[len(queue)-1] // depth first keeps the queue short
				queue = queue[:len(queue)-1]
				mu.Unlock()

				subdirs, r, tf := readDir(dir)

				mu.Lock()
				queue = append(queue, subdirs...)
				pending += len(subdirs) - 1
				recs = append(recs, r...)
				temps = append(temps, tf...)
				if len(subdirs) > 0 || pending == 0 {
					cond.Broadcast()
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return recs, temps
}

// walkOrderLess orders slash-separated relative paths the way filepath.WalkDir visits them: component by
// component, each compared bytewise. That is a bytewise comparison in which '/' sorts before every other byte.
func walkOrderLess(a, b string) bool {
	n := min(len(a), len(b))
	for i := 0; i < n; i++ {
		ca, cb := a[i], b[i]
		if ca == cb {
			continue
		}
		if ca == '/' {
			return true
		}
		if cb == '/' {
			return false
		}
		return ca < cb
	}
	return len(a) < len(b)
}

// groupByInode turns the files of one tier, in walk order, into inode groups (hardlinks inside the storage root
// share one group).
func groupByInode(
	cfg *config.Config,
	t config.TierConfig,
	recs []fileRec,
	fileHeat map[string]float64,
	dirHeat map[string]float64,
	clock idleClock,
	nowUnix int64,
) []*InodeGroup {
	byIno := make(map[uint64]*InodeGroup)
	var ordered []*InodeGroup
	for i := range recs {
		f := &recs[i]
		relSlash := f.rel
		relDir := filepath.ToSlash(filepath.Dir(relSlash))

		fHeat := fileHeat[relSlash]
		dHeat := dirHeat[relDir]
		minR, maxR, ruleName := cfg.AllowedRankRange(relSlash, f.size)

		lastTouch := clock.lastTouch(relSlash, f.mtS, f.atS)
		idleDays := 0.0
		if nowUnix > lastTouch {
			idleDays = float64(nowUnix-lastTouch) / 86400.0
		}

		if existing, found := byIno[f.ino]; found && f.ino != 0 {
			existing.RelPaths = append(existing.RelPaths, relSlash)
			if fHeat > existing.HeatScore {
				existing.HeatScore = fHeat
			}
			if dHeat > existing.DirHeat {
				existing.DirHeat = dHeat
			}
			if idleDays < existing.IdleDays {
				existing.IdleDays = idleDays
			}
			if minR > existing.MinRank {
				existing.MinRank = minR
			}
			if maxR < existing.MaxRank {
				existing.MaxRank = maxR
				existing.MatchedRule = ruleName
			}
			continue
		}

		grp := &InodeGroup{
			TierID:      t.ID,
			TierRank:    t.Rank,
			Dev:         f.dev,
			Ino:         f.ino,
			Nlink:       f.nlink,
			Size:        f.size,
			AtimeSec:    f.atS,
			AtimeNsec:   f.atNs,
			MtimeSec:    f.mtS,
			MtimeNsec:   f.mtNs,
			Mode:        f.mode,
			Uid:         f.uid,
			Gid:         f.gid,
			RelPaths:    []string{relSlash},
			HeatScore:   fHeat,
			DirHeat:     dHeat,
			IdleDays:    idleDays,
			MinRank:     minR,
			MaxRank:     maxR,
			MatchedRule: ruleName,
		}
		if f.ino != 0 {
			byIno[f.ino] = grp
		}
		ordered = append(ordered, grp)
	}
	return ordered
}
