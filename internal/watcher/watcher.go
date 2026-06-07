// Package watcher abstracts the kernel-side FS event source. The agent talks
// to this interface; backends pick the right primitive (fsnotify on macOS,
// inotify/fanotify on Linux). All backends emit the same FSEvent stream.
package watcher

import "context"

// Op is the platform-neutral event kind. Mirrors events.Op but lives here to
// keep the watcher self-contained.
type Op string

const (
	OpCreate   Op = "create"
	OpModify   Op = "modify"
	OpDelete   Op = "delete"
	OpRename   Op = "rename"
	OpOverflow Op = "overflow" // watcher dropped events; consumer must rescan
)

// Event is what a backend emits. Path is absolute on the local filesystem;
// the producer is responsible for converting it to a root-relative path
// before publishing.
type Event struct {
	Op      Op
	Path    string
	OldPath string // set on rename
	IsDir   bool
}

// Watcher is the contract every backend implements.
type Watcher interface {
	// Watch begins watching root recursively. The returned channel closes when
	// ctx is cancelled or the watcher errors. Events for the same path arrive
	// in FIFO order; events across paths may be reordered.
	Watch(ctx context.Context, root string) (<-chan Event, error)

	// Close releases any kernel resources held by the backend.
	Close() error
}
