package tunnel

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/fsnotify/fsnotify"
)

// DefaultSyncIgnores are excluded from in-cluster file sync unless explicitly overridden.
var DefaultSyncIgnores = []string{
	".git",
	"node_modules",
	".next",
	".nuxt",
	"dist",
	"build",
	"bin",
	".klados",
	".DS_Store",
	"*.swp",
	"*.tmp",
	"*~",
}

// SyncWatcherConfig configures incremental local -> pod file synchronization.
type SyncWatcherConfig struct {
	RootDir        string
	IgnorePatterns []string
	Debounce       time.Duration
	MaxFileBytes   int64
	Logger         func(format string, args ...any)
}

// SyncWatcher performs an initial workspace upload and streams debounced fsnotify deltas
// to a sync-mode klados-tunnel sidecar via SessionManager.
type SyncWatcher struct {
	cfg     SyncWatcherConfig
	ignores []string
}

// NewSyncWatcher constructs a validated SyncWatcher.
func NewSyncWatcher(cfg SyncWatcherConfig) (*SyncWatcher, error) {
	if strings.TrimSpace(cfg.RootDir) == "" {
		return nil, fmt.Errorf("sync root directory is required")
	}
	absRoot, err := filepath.Abs(cfg.RootDir)
	if err != nil {
		return nil, err
	}
	cfg.RootDir = absRoot
	if cfg.Debounce <= 0 {
		cfg.Debounce = 120 * time.Millisecond
	}
	if cfg.MaxFileBytes <= 0 {
		cfg.MaxFileBytes = 8 << 20 // 8 MiB per synced file
	}
	if cfg.Logger == nil {
		cfg.Logger = func(string, ...any) {}
	}
	ignores := make([]string, 0, len(DefaultSyncIgnores)+len(cfg.IgnorePatterns))
	ignores = append(ignores, DefaultSyncIgnores...)
	ignores = append(ignores, cfg.IgnorePatterns...)
	return &SyncWatcher{cfg: cfg, ignores: ignores}, nil
}

// ShouldIgnore returns true if relSlashPath (slash-separated path relative to RootDir) matches any ignore rule.
func (w *SyncWatcher) ShouldIgnore(relSlashPath string) bool {
	if relSlashPath == "" || relSlashPath == "." {
		return false
	}
	segs := strings.Split(relSlashPath, "/")
	for _, pat := range w.ignores {
		pat = strings.TrimSpace(pat)
		if pat == "" {
			continue
		}
		pat = strings.TrimSuffix(pat, "/")
		if strings.Contains(pat, "/") {
			if ok, err := path.Match(pat, relSlashPath); err == nil && ok {
				return true
			}
			if strings.HasPrefix(relSlashPath, pat+"/") || relSlashPath == pat {
				return true
			}
			continue
		}
		for _, seg := range segs {
			if ok, err := path.Match(pat, seg); err == nil && ok {
				return true
			}
		}
	}
	return false
}

// InitialSync uploads all non-ignored files under RootDir to the remote tunnel client in batches.
func (w *SyncWatcher) InitialSync(ctx context.Context, cl *Client) (int, error) {
	var ops []SyncOp
	var batchBytes int64
	total := 0

	flush := func() error {
		if len(ops) == 0 {
			return nil
		}
		n, err := cl.ApplySyncBatch(ctx, ops)
		if err != nil {
			return err
		}
		total += n
		ops = ops[:0]
		batchBytes = 0
		return nil
	}

	err := filepath.WalkDir(w.cfg.RootDir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		rel, err := filepath.Rel(w.cfg.RootDir, p)
		if err != nil || rel == "." {
			return nil
		}
		relSlash := filepath.ToSlash(rel)
		if w.ShouldIgnore(relSlash) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		if d.IsDir() {
			ops = append(ops, SyncOp{
				Op:   SyncOpMkdir,
				Path: relSlash,
				Mode: uint32(info.Mode().Perm()),
			})
			return nil
		}
		if info.Size() > w.cfg.MaxFileBytes {
			w.cfg.Logger("sync: skipping large file %s (%d bytes)", relSlash, info.Size())
			return nil
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return nil
		}
		if batchBytes+int64(len(data)) > int64(MaxSyncFrameBytes/2) && len(ops) > 0 {
			if err := flush(); err != nil {
				return err
			}
		}
		ops = append(ops, SyncOp{
			Op:   SyncOpUpsert,
			Path: relSlash,
			Mode: uint32(info.Mode().Perm()),
			Data: data,
		})
		batchBytes += int64(len(data))
		return nil
	})
	if err != nil {
		return total, err
	}
	if err := flush(); err != nil {
		return total, err
	}
	return total, nil
}

// Watch runs InitialSync and then watches RootDir recursively, streaming debounced deltas until ctx is cancelled.
func (w *SyncWatcher) Watch(ctx context.Context, getClient func() *Client) error {
	if cl := getClient(); cl != nil {
		n, err := w.InitialSync(ctx, cl)
		if err != nil {
			return fmt.Errorf("initial sync: %w", err)
		}
		w.cfg.Logger("initial sync complete (%d items)", n)
	}

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return fmt.Errorf("create fsnotify watcher: %w", err)
	}
	defer watcher.Close()

	addDirTree := func(root string) error {
		return filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil || !d.IsDir() {
				return nil
			}
			rel, err := filepath.Rel(w.cfg.RootDir, p)
			if err != nil {
				return nil
			}
			if rel != "." && w.ShouldIgnore(filepath.ToSlash(rel)) {
				return filepath.SkipDir
			}
			return watcher.Add(p)
		})
	}
	if err := addDirTree(w.cfg.RootDir); err != nil {
		return fmt.Errorf("watch directories: %w", err)
	}

	pending := make(map[string]struct{})
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()

	flushPending := func() {
		if len(pending) == 0 {
			return
		}
		paths := make([]string, 0, len(pending))
		for p := range pending {
			paths = append(paths, p)
		}
		sort.Strings(paths)
		pending = make(map[string]struct{})

		var ops []SyncOp
		for _, absPath := range paths {
			rel, err := filepath.Rel(w.cfg.RootDir, absPath)
			if err != nil || rel == "." {
				continue
			}
			relSlash := filepath.ToSlash(rel)
			if w.ShouldIgnore(relSlash) {
				continue
			}
			info, statErr := os.Lstat(absPath)
			if os.IsNotExist(statErr) {
				ops = append(ops, SyncOp{Op: SyncOpDelete, Path: relSlash})
				continue
			}
			if statErr != nil || info.Mode()&os.ModeSymlink != 0 {
				continue
			}
			if info.IsDir() {
				_ = addDirTree(absPath)
				ops = append(ops, SyncOp{Op: SyncOpMkdir, Path: relSlash, Mode: uint32(info.Mode().Perm())})
				continue
			}
			if info.Size() > w.cfg.MaxFileBytes {
				continue
			}
			data, readErr := os.ReadFile(absPath)
			if readErr != nil {
				continue
			}
			ops = append(ops, SyncOp{
				Op:   SyncOpUpsert,
				Path: relSlash,
				Mode: uint32(info.Mode().Perm()),
				Data: data,
			})
		}
		if len(ops) == 0 {
			return
		}
		cl := getClient()
		if cl == nil || cl.IsClosed() {
			w.cfg.Logger("sync: tunnel disconnected, skipping batch of %d ops", len(ops))
			return
		}
		applyCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		n, err := cl.ApplySyncBatch(applyCtx, ops)
		cancel()
		if err != nil {
			w.cfg.Logger("sync: batch failed: %v", err)
			return
		}
		w.cfg.Logger("synced %d file change(s)", n)
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case ev, ok := <-watcher.Events:
			if !ok {
				return nil
			}
			rel, err := filepath.Rel(w.cfg.RootDir, ev.Name)
			if err != nil || rel == "." {
				continue
			}
			if w.ShouldIgnore(filepath.ToSlash(rel)) {
				continue
			}
			pending[ev.Name] = struct{}{}
			if ev.Op&(fsnotify.Create) != 0 {
				if info, statErr := os.Stat(ev.Name); statErr == nil && info.IsDir() {
					_ = addDirTree(ev.Name)
				}
			}
			timer.Reset(w.cfg.Debounce)
		case watchErr, ok := <-watcher.Errors:
			if !ok {
				return nil
			}
			w.cfg.Logger("sync watcher error: %v", watchErr)
		case <-timer.C:
			flushPending()
		}
	}
}
