// Package pipeline glues the watcher → blobstore → bus producer path together
// and the bus → blobstore → filesystem consumer path. Both run inside the
// same agent process; together they form the bidirectional sync.
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/datapipes/fs-agent/internal/blobstore"
	"github.com/datapipes/fs-agent/internal/bus"
	"github.com/datapipes/fs-agent/internal/events"
	"github.com/datapipes/fs-agent/internal/hasher"
	"github.com/datapipes/fs-agent/internal/manifest"
	"github.com/datapipes/fs-agent/internal/sequence"
	"github.com/datapipes/fs-agent/internal/watcher"
	"github.com/google/uuid"
)

// ProducerConfig wires up everything the producer needs.
type ProducerConfig struct {
	Origin     string
	Root       string
	Blob       blobstore.Store
	Bus        bus.Bus
	Manifest   *manifest.Store
	Seq        *sequence.Counter
	Logger     *log.Logger
	Debounce   time.Duration // per-path quiescence window before hashing
	MaxInFlight int           // bound on concurrent uploads
}

// Producer drives the watcher → bus path for one watched root.
type Producer struct {
	cfg ProducerConfig

	mu      sync.Mutex
	pending map[string]*pathState
	sem     chan struct{}
}

type pathState struct {
	timer    *time.Timer
	op       watcher.Op
	oldPath  string // for rename events
	isDir    bool
}

// NewProducer constructs a Producer with sane defaults.
func NewProducer(cfg ProducerConfig) (*Producer, error) {
	if cfg.Origin == "" {
		return nil, errors.New("producer: origin required")
	}
	if cfg.Root == "" {
		return nil, errors.New("producer: root required")
	}
	if cfg.Blob == nil || cfg.Bus == nil || cfg.Manifest == nil || cfg.Seq == nil {
		return nil, errors.New("producer: blob/bus/manifest/seq required")
	}
	if cfg.Debounce <= 0 {
		cfg.Debounce = 300 * time.Millisecond
	}
	if cfg.MaxInFlight <= 0 {
		cfg.MaxInFlight = 8
	}
	if cfg.Logger == nil {
		cfg.Logger = log.New(os.Stderr, "[producer] ", log.LstdFlags|log.Lmicroseconds)
	}
	abs, err := filepath.Abs(cfg.Root)
	if err != nil {
		return nil, err
	}
	cfg.Root = abs
	return &Producer{
		cfg:     cfg,
		pending: map[string]*pathState{},
		sem:     make(chan struct{}, cfg.MaxInFlight),
	}, nil
}

// Run consumes the watcher channel until ctx is cancelled. Each event is
// debounced; once the per-path window goes quiet, the file is hashed,
// uploaded, and published. Run does not return errors fatally — it logs
// and moves on so a single bad file can't kill the agent.
func (p *Producer) Run(ctx context.Context, evCh <-chan watcher.Event) {
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-evCh:
			if !ok {
				return
			}
			p.schedule(ctx, ev)
		}
	}
}

// schedule resets the debounce timer for the affected path.
func (p *Producer) schedule(ctx context.Context, ev watcher.Event) {
	if ev.Op == watcher.OpOverflow {
		p.cfg.Logger.Printf("watcher overflow on %s — full rescan would be ideal", ev.Path)
		// PoC: a full rescan helper is out of scope; the watcher itself
		// re-arms on directory create so steady state recovers. Mark this
		// for production work.
		return
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	state, ok := p.pending[ev.Path]
	if !ok {
		state = &pathState{}
		p.pending[ev.Path] = state
	}

	// Promote op: delete > rename > modify > create. Whatever the final state
	// looks like at fire-time is what we publish.
	switch {
	case ev.Op == watcher.OpDelete:
		state.op = watcher.OpDelete
	case ev.Op == watcher.OpRename:
		state.op = watcher.OpRename
		state.oldPath = ev.OldPath
	case state.op != watcher.OpDelete && state.op != watcher.OpRename:
		state.op = ev.Op
	}
	state.isDir = state.isDir || ev.IsDir

	if state.timer != nil {
		state.timer.Stop()
	}
	state.timer = time.AfterFunc(p.cfg.Debounce, func() {
		p.flush(ctx, ev.Path)
	})
}

func (p *Producer) flush(ctx context.Context, path string) {
	p.mu.Lock()
	state, ok := p.pending[path]
	if !ok {
		p.mu.Unlock()
		return
	}
	delete(p.pending, path)
	p.mu.Unlock()

	// Bound concurrency.
	select {
	case p.sem <- struct{}{}:
	case <-ctx.Done():
		return
	}
	defer func() { <-p.sem }()

	if err := p.process(ctx, path, state); err != nil {
		p.cfg.Logger.Printf("process %s: %v", path, err)
	}
}

func (p *Producer) process(ctx context.Context, path string, state *pathState) error {
	switch state.op {
	case watcher.OpDelete:
		return p.handleDelete(ctx, path)
	case watcher.OpRename:
		return p.handleRename(ctx, state.oldPath, path)
	default:
		return p.handleUpsert(ctx, path)
	}
}

// handleUpsert covers OpCreate and OpModify — the bytes might still be
// there, might be a dir, might be gone (raced with a delete). Stat decides.
func (p *Producer) handleUpsert(ctx context.Context, path string) error {
	rel, err := p.rel(path)
	if err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			// Disappeared mid-debounce — emit a delete instead.
			return p.publishDelete(ctx, rel)
		}
		return fmt.Errorf("stat: %w", err)
	}

	if info.IsDir() {
		return p.publishDirUpsert(ctx, rel, info)
	}

	// Hash file
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return p.publishDelete(ctx, rel)
		}
		return fmt.Errorf("open: %w", err)
	}
	hash, size, err := hasher.Sum(f)
	_ = f.Close()
	if err != nil {
		return err
	}

	// Skip publish if local manifest already has this hash for this path.
	if existing, ok := p.cfg.Manifest.Get(rel); ok && existing.Hash == hash && !existing.IsDir {
		return nil
	}

	// Upload to blobstore (dedupes via HEAD inside PutIfAbsent).
	f2, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("reopen for upload: %w", err)
	}
	existed, err := p.cfg.Blob.PutIfAbsent(ctx, hash, size, f2)
	_ = f2.Close()
	if err != nil {
		return fmt.Errorf("blob upload: %w", err)
	}
	if existed {
		p.cfg.Logger.Printf("dedup: %s hash=%s", rel, hash[:12])
	} else {
		p.cfg.Logger.Printf("uploaded blob: %s hash=%s size=%d", rel, hash[:12], size)
	}

	seq, err := p.cfg.Seq.Next()
	if err != nil {
		return err
	}
	op := events.OpModify
	if _, ok := p.cfg.Manifest.Get(rel); !ok {
		op = events.OpCreate
	}
	ev := &events.FSEvent{
		Schema:        events.SchemaVersion,
		EventID:       uuid.NewString(),
		Origin:        p.cfg.Origin,
		Seq:           seq,
		Op:            op,
		Path:          rel,
		Hash:          hash,
		Size:          size,
		Mode:          uint32(info.Mode().Perm()),
		MtimeUnixNano: info.ModTime().UnixNano(),
		EmitUnixNano:  time.Now().UnixNano(),
	}
	if err := p.cfg.Bus.Publish(ctx, ev); err != nil {
		return fmt.Errorf("publish: %w", err)
	}
	if err := p.cfg.Manifest.Put(rel, manifest.Entry{
		Hash: hash, Size: size, Mode: ev.Mode, Origin: p.cfg.Origin, Seq: seq,
	}); err != nil {
		return fmt.Errorf("manifest write: %w", err)
	}
	p.cfg.Logger.Printf("published %s %s seq=%d", op, rel, seq)
	return nil
}

func (p *Producer) publishDirUpsert(ctx context.Context, rel string, info os.FileInfo) error {
	if existing, ok := p.cfg.Manifest.Get(rel); ok && existing.IsDir {
		return nil
	}
	seq, err := p.cfg.Seq.Next()
	if err != nil {
		return err
	}
	ev := &events.FSEvent{
		Schema:        events.SchemaVersion,
		EventID:       uuid.NewString(),
		Origin:        p.cfg.Origin,
		Seq:           seq,
		Op:            events.OpCreate,
		Path:          rel,
		Mode:          uint32(info.Mode().Perm()),
		IsDir:         true,
		MtimeUnixNano: info.ModTime().UnixNano(),
		EmitUnixNano:  time.Now().UnixNano(),
	}
	if err := p.cfg.Bus.Publish(ctx, ev); err != nil {
		return err
	}
	return p.cfg.Manifest.Put(rel, manifest.Entry{
		IsDir: true, Mode: ev.Mode, Origin: p.cfg.Origin, Seq: seq,
	})
}

func (p *Producer) handleDelete(ctx context.Context, path string) error {
	rel, err := p.rel(path)
	if err != nil {
		return err
	}
	if _, ok := p.cfg.Manifest.Get(rel); !ok {
		// Nothing to delete; suppress spurious deletes (e.g. .DS_Store gone).
		return nil
	}
	return p.publishDelete(ctx, rel)
}

func (p *Producer) publishDelete(ctx context.Context, rel string) error {
	seq, err := p.cfg.Seq.Next()
	if err != nil {
		return err
	}
	ev := &events.FSEvent{
		Schema:       events.SchemaVersion,
		EventID:      uuid.NewString(),
		Origin:       p.cfg.Origin,
		Seq:          seq,
		Op:           events.OpDelete,
		Path:         rel,
		EmitUnixNano: time.Now().UnixNano(),
	}
	if err := p.cfg.Bus.Publish(ctx, ev); err != nil {
		return err
	}
	p.cfg.Logger.Printf("published delete %s seq=%d", rel, seq)
	return p.cfg.Manifest.Delete(rel)
}

func (p *Producer) handleRename(ctx context.Context, oldAbs, newAbs string) error {
	oldRel, err := p.rel(oldAbs)
	if err != nil {
		return err
	}
	newRel, err := p.rel(newAbs)
	if err != nil {
		return err
	}
	existing, ok := p.cfg.Manifest.Get(oldRel)
	if !ok {
		// Treat as create on new path.
		return p.handleUpsert(ctx, newAbs)
	}
	seq, err := p.cfg.Seq.Next()
	if err != nil {
		return err
	}
	ev := &events.FSEvent{
		Schema:       events.SchemaVersion,
		EventID:      uuid.NewString(),
		Origin:       p.cfg.Origin,
		Seq:          seq,
		Op:           events.OpRename,
		Path:         newRel,
		OldPath:      oldRel,
		Hash:         existing.Hash,
		Size:         existing.Size,
		Mode:         existing.Mode,
		IsDir:        existing.IsDir,
		EmitUnixNano: time.Now().UnixNano(),
	}
	if err := p.cfg.Bus.Publish(ctx, ev); err != nil {
		return err
	}
	if err := p.cfg.Manifest.Rename(oldRel, newRel, seq, p.cfg.Origin); err != nil {
		return err
	}
	p.cfg.Logger.Printf("published rename %s → %s seq=%d", oldRel, newRel, seq)
	return nil
}

// rel converts an absolute path into one relative to the producer's root.
func (p *Producer) rel(abs string) (string, error) {
	if !strings.HasPrefix(abs, p.cfg.Root) {
		return "", fmt.Errorf("path %q outside watched root %q", abs, p.cfg.Root)
	}
	rel, err := filepath.Rel(p.cfg.Root, abs)
	if err != nil {
		return "", err
	}
	// Normalize so peers on different roots see the same key.
	return filepath.ToSlash(rel), nil
}

// HashAndUploadStream lets callers (e.g. bootstrap rescans) upload an
// arbitrary byte stream. Returns the resulting hash + size.
func HashAndUploadStream(ctx context.Context, store blobstore.Store, r io.Reader) (string, int64, error) {
	// Buffer to a temp file so we can hash first, then upload with a known
	// size. Fine for the PoC; production should stream-hash via a chunked
	// multipart upload.
	tmp, err := os.CreateTemp("", "fs-agent-upload-*")
	if err != nil {
		return "", 0, err
	}
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
	}()
	tee := hasher.NewTeeWriter(tmp)
	if _, err := io.Copy(tee, r); err != nil {
		return "", 0, err
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		return "", 0, err
	}
	hash := tee.Sum()
	size := tee.Bytes()
	if _, err := store.PutIfAbsent(ctx, hash, size, tmp); err != nil {
		return "", 0, err
	}
	return hash, size, nil
}
