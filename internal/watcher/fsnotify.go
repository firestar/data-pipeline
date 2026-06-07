package watcher

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
)

// FSNotify is a cross-platform watcher backed by github.com/fsnotify/fsnotify.
// fsnotify itself is not recursive, so we walk the tree once on Start and
// add a fresh watch on every newly-created directory. The producer treats
// every CREATE on a regular file as needing a hash; the quiescence timer in
// the producer (not here) is what guarantees we hash the final bytes.
type FSNotify struct {
	debounce time.Duration
	ignore   []string

	mu    sync.Mutex
	inner *fsnotify.Watcher
	root  string

	// pending rename source — fsnotify reports rename as one event with the
	// OLD path, then a CREATE on the NEW path. We stitch them with a tiny
	// timing window.
	pendingRename pendingRename
}

type pendingRename struct {
	path  string
	at    time.Time
	isDir bool
}

// Options tune the backend. Zero values are reasonable defaults.
type Options struct {
	// Debounce is the window during which a rename-from waits for its paired
	// create. 200ms is plenty on macOS and Linux.
	Debounce time.Duration

	// Ignore is a list of path-substrings (case-sensitive) that should be
	// dropped before emission. Use it for .tmp staging dirs etc.
	Ignore []string
}

// NewFSNotify constructs a watcher with the given options.
func NewFSNotify(opt Options) (*FSNotify, error) {
	if opt.Debounce <= 0 {
		opt.Debounce = 200 * time.Millisecond
	}
	w, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("create fsnotify watcher: %w", err)
	}
	return &FSNotify{
		debounce: opt.Debounce,
		ignore:   append([]string(nil), opt.Ignore...),
		inner:    w,
	}, nil
}

// Close releases the inner fsnotify watcher.
func (f *FSNotify) Close() error {
	if f.inner == nil {
		return nil
	}
	return f.inner.Close()
}

// Watch arms the watcher on root and returns a channel of events. The
// channel closes when ctx is done or the watcher errors out fatally.
func (f *FSNotify) Watch(ctx context.Context, root string) (<-chan Event, error) {
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("abs root: %w", err)
	}
	info, err := os.Stat(abs)
	if err != nil {
		return nil, fmt.Errorf("stat root: %w", err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("watch root %q is not a directory", abs)
	}

	f.mu.Lock()
	f.root = abs
	f.mu.Unlock()

	if err := f.addRecursive(abs); err != nil {
		return nil, err
	}

	out := make(chan Event, 1024)
	go f.run(ctx, out)
	return out, nil
}

func (f *FSNotify) addRecursive(root string) error {
	return filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			// Don't abort the entire walk for one bad entry — drop a warning to
			// stderr and continue.
			return nil
		}
		if !d.IsDir() {
			return nil
		}
		if f.shouldIgnore(p) {
			return filepath.SkipDir
		}
		if err := f.inner.Add(p); err != nil {
			return fmt.Errorf("add watch %q: %w", p, err)
		}
		return nil
	})
}

func (f *FSNotify) shouldIgnore(path string) bool {
	for _, pat := range f.ignore {
		if pat == "" {
			continue
		}
		if strings.Contains(path, pat) {
			return true
		}
	}
	return false
}

func (f *FSNotify) run(ctx context.Context, out chan<- Event) {
	defer close(out)

	for {
		select {
		case <-ctx.Done():
			return

		case ev, ok := <-f.inner.Events:
			if !ok {
				return
			}
			f.handle(ctx, ev, out)

		case err, ok := <-f.inner.Errors:
			if !ok {
				return
			}
			// fsnotify error channel is rare; surface as overflow so the
			// consumer rescans the root.
			select {
			case out <- Event{Op: OpOverflow, Path: f.rootSnapshot()}:
			case <-ctx.Done():
				return
			}
			if errors.Is(err, fsnotify.ErrEventOverflow) {
				continue
			}
		}
	}
}

func (f *FSNotify) rootSnapshot() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.root
}

func (f *FSNotify) handle(ctx context.Context, ev fsnotify.Event, out chan<- Event) {
	if f.shouldIgnore(ev.Name) {
		return
	}

	// Detect directory-vs-file using a fresh stat for create/write; for delete
	// it doesn't matter because the inode is gone.
	isDir := false
	if ev.Op&(fsnotify.Create|fsnotify.Write) != 0 {
		if st, err := os.Stat(ev.Name); err == nil {
			isDir = st.IsDir()
		}
	}

	// Resolve pending rename if any.
	f.mu.Lock()
	pending := f.pendingRename
	if pending.path != "" && time.Since(pending.at) > f.debounce {
		// stale; flush as delete and clear
		old := pending
		f.pendingRename = pendingRename{}
		f.mu.Unlock()
		f.emit(ctx, out, Event{Op: OpDelete, Path: old.path, IsDir: old.isDir})
		f.mu.Lock()
		pending = f.pendingRename
	}

	switch {
	case ev.Op&fsnotify.Rename != 0:
		// fsnotify reports rename as: rename-old + create-new (separate events).
		// Stash the source; the next CREATE within the debounce window will
		// stitch into OpRename.
		f.pendingRename = pendingRename{path: ev.Name, at: time.Now(), isDir: isDir}
		f.mu.Unlock()
		return

	case ev.Op&fsnotify.Create != 0:
		if pending.path != "" {
			// Stitch into rename
			f.pendingRename = pendingRename{}
			f.mu.Unlock()
			if isDir {
				if err := f.inner.Add(ev.Name); err != nil {
					// continue — emission still useful, watcher may catch up later
					_ = err
				}
			}
			f.emit(ctx, out, Event{Op: OpRename, Path: ev.Name, OldPath: pending.path, IsDir: pending.isDir || isDir})
			return
		}
		f.mu.Unlock()
		if isDir {
			// Recursively arm the new subtree so we don't miss children.
			_ = f.addRecursive(ev.Name)
			f.emit(ctx, out, Event{Op: OpCreate, Path: ev.Name, IsDir: true})
			return
		}
		f.emit(ctx, out, Event{Op: OpCreate, Path: ev.Name, IsDir: false})
		return

	case ev.Op&fsnotify.Write != 0:
		f.mu.Unlock()
		if isDir {
			return // directory mtime; ignored
		}
		f.emit(ctx, out, Event{Op: OpModify, Path: ev.Name, IsDir: false})
		return

	case ev.Op&fsnotify.Remove != 0:
		f.mu.Unlock()
		f.emit(ctx, out, Event{Op: OpDelete, Path: ev.Name})
		return

	default:
		// chmod and similar — uninteresting
		f.mu.Unlock()
	}
}

func (f *FSNotify) emit(ctx context.Context, out chan<- Event, e Event) {
	select {
	case out <- e:
	case <-ctx.Done():
	}
}
