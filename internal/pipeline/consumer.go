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

	"github.com/datapipes/fs-agent/internal/blobstore"
	"github.com/datapipes/fs-agent/internal/bus"
	"github.com/datapipes/fs-agent/internal/events"
	"github.com/datapipes/fs-agent/internal/hasher"
	"github.com/datapipes/fs-agent/internal/manifest"
)

// ConsumerConfig wires up the bus → filesystem path.
type ConsumerConfig struct {
	Origin   string // local origin; we skip events we produced
	Root     string // local watched root
	Group    string // consumer group id
	Bus      bus.Bus
	Blob     blobstore.Store
	Manifest *manifest.Store
	Logger   *log.Logger
}

// Consumer applies received events to the local filesystem.
type Consumer struct {
	cfg     ConsumerConfig
	rootAbs string
}

// NewConsumer constructs a Consumer.
func NewConsumer(cfg ConsumerConfig) (*Consumer, error) {
	if cfg.Origin == "" || cfg.Root == "" || cfg.Group == "" {
		return nil, errors.New("consumer: origin/root/group required")
	}
	if cfg.Bus == nil || cfg.Blob == nil || cfg.Manifest == nil {
		return nil, errors.New("consumer: bus/blob/manifest required")
	}
	if cfg.Logger == nil {
		cfg.Logger = log.New(os.Stderr, "[consumer] ", log.LstdFlags|log.Lmicroseconds)
	}
	abs, err := filepath.Abs(cfg.Root)
	if err != nil {
		return nil, err
	}
	return &Consumer{cfg: cfg, rootAbs: abs}, nil
}

// Run subscribes to the bus and applies events until ctx is cancelled.
func (c *Consumer) Run(ctx context.Context) error {
	ch, err := c.cfg.Bus.Subscribe(ctx, c.cfg.Group, c.cfg.Origin)
	if err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case d, ok := <-ch:
			if !ok {
				return nil
			}
			if err := c.apply(ctx, d.Event); err != nil {
				c.cfg.Logger.Printf("apply %s %s: %v", d.Event.Op, d.Event.Path, err)
				// Don't ack on apply failure — let the bus redeliver.
				continue
			}
			if err := d.Ack(); err != nil {
				c.cfg.Logger.Printf("ack %s %s: %v", d.Event.Op, d.Event.Path, err)
			}
		}
	}
}

// apply is the inner per-event handler. Returns nil on a successful apply
// (including a no-op for a stale replay).
func (c *Consumer) apply(ctx context.Context, ev *events.FSEvent) error {
	if ev.Origin == c.cfg.Origin {
		return nil
	}
	// Per-(origin, path) seq check: if we have a newer state for this path,
	// drop the event. This is the idempotency anchor.
	if existing, ok := c.cfg.Manifest.Get(ev.Path); ok {
		if existing.Origin == ev.Origin && existing.Seq >= ev.Seq {
			c.cfg.Logger.Printf("drop stale %s %s seq=%d (have %d)", ev.Op, ev.Path, ev.Seq, existing.Seq)
			return nil
		}
	}

	switch ev.Op {
	case events.OpDelete:
		return c.applyDelete(ev)
	case events.OpRename:
		return c.applyRename(ev)
	case events.OpCreate, events.OpModify:
		return c.applyUpsert(ctx, ev)
	default:
		return fmt.Errorf("unknown op %q", ev.Op)
	}
}

func (c *Consumer) applyUpsert(ctx context.Context, ev *events.FSEvent) error {
	absPath := c.abs(ev.Path)
	if ev.IsDir {
		if err := os.MkdirAll(absPath, os.FileMode(ev.Mode)|0o755); err != nil {
			return fmt.Errorf("mkdir: %w", err)
		}
		return c.cfg.Manifest.Put(ev.Path, manifest.Entry{
			IsDir: true, Mode: ev.Mode, Origin: ev.Origin, Seq: ev.Seq,
		})
	}

	// Short-circuit if local file already matches the target hash.
	if existing, ok := c.cfg.Manifest.Get(ev.Path); ok && existing.Hash == ev.Hash {
		// Hash matches; just update the manifest seq so we don't redeliver.
		return c.cfg.Manifest.Put(ev.Path, manifest.Entry{
			Hash: existing.Hash, Size: existing.Size, Mode: existing.Mode,
			Origin: ev.Origin, Seq: ev.Seq, IsDir: existing.IsDir,
		})
	}

	if err := os.MkdirAll(filepath.Dir(absPath), 0o755); err != nil {
		return fmt.Errorf("mkdir parent: %w", err)
	}

	rdr, _, err := c.cfg.Blob.Get(ctx, ev.Hash)
	if err != nil {
		return fmt.Errorf("blob get: %w", err)
	}
	defer rdr.Close()

	tmp, err := os.CreateTemp(filepath.Dir(absPath), ".fs-agent-*")
	if err != nil {
		return fmt.Errorf("temp file: %w", err)
	}
	tmpPath := tmp.Name()
	defer func() {
		// Best-effort cleanup if rename fails.
		_ = os.Remove(tmpPath)
	}()

	tee := hasher.NewTeeWriter(tmp)
	written, err := io.Copy(tee, rdr)
	if err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write tmp: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("fsync tmp: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close tmp: %w", err)
	}

	if tee.Sum() != ev.Hash {
		return fmt.Errorf("hash mismatch on %s: got %s want %s", ev.Path, tee.Sum(), ev.Hash)
	}
	if ev.Size != 0 && written != ev.Size {
		return fmt.Errorf("size mismatch on %s: got %d want %d", ev.Path, written, ev.Size)
	}

	if ev.Mode != 0 {
		if err := os.Chmod(tmpPath, os.FileMode(ev.Mode)); err != nil {
			// Non-fatal on platforms with limited chmod support.
			c.cfg.Logger.Printf("chmod %s: %v", tmpPath, err)
		}
	}
	if err := os.Rename(tmpPath, absPath); err != nil {
		return fmt.Errorf("rename into place: %w", err)
	}
	c.cfg.Logger.Printf("applied %s %s seq=%d hash=%s", ev.Op, ev.Path, ev.Seq, ev.Hash[:12])

	return c.cfg.Manifest.Put(ev.Path, manifest.Entry{
		Hash: ev.Hash, Size: written, Mode: ev.Mode,
		Origin: ev.Origin, Seq: ev.Seq,
	})
}

func (c *Consumer) applyDelete(ev *events.FSEvent) error {
	absPath := c.abs(ev.Path)
	if err := os.RemoveAll(absPath); err != nil {
		return fmt.Errorf("remove: %w", err)
	}
	c.cfg.Logger.Printf("applied delete %s seq=%d", ev.Path, ev.Seq)
	return c.cfg.Manifest.Delete(ev.Path)
}

func (c *Consumer) applyRename(ev *events.FSEvent) error {
	oldAbs := c.abs(ev.OldPath)
	newAbs := c.abs(ev.Path)
	if err := os.MkdirAll(filepath.Dir(newAbs), 0o755); err != nil {
		return fmt.Errorf("mkdir parent for rename: %w", err)
	}
	if _, err := os.Lstat(oldAbs); err != nil {
		// Source not present — fall back to a fresh fetch of the bytes if we
		// have a hash, else treat as a no-op (the peer was out of sync).
		if ev.Hash != "" {
			return c.applyUpsert(context.Background(), &events.FSEvent{
				Schema:        ev.Schema,
				EventID:       ev.EventID,
				Origin:        ev.Origin,
				Seq:           ev.Seq,
				Op:            events.OpCreate,
				Path:          ev.Path,
				Hash:          ev.Hash,
				Size:          ev.Size,
				Mode:          ev.Mode,
				IsDir:         ev.IsDir,
				MtimeUnixNano: ev.MtimeUnixNano,
				EmitUnixNano:  ev.EmitUnixNano,
			})
		}
		return nil
	}
	if err := os.Rename(oldAbs, newAbs); err != nil {
		return fmt.Errorf("rename: %w", err)
	}
	c.cfg.Logger.Printf("applied rename %s → %s seq=%d", ev.OldPath, ev.Path, ev.Seq)
	return c.cfg.Manifest.Rename(ev.OldPath, ev.Path, ev.Seq, ev.Origin)
}

func (c *Consumer) abs(rel string) string {
	clean := strings.TrimPrefix(filepath.FromSlash(rel), string(os.PathSeparator))
	return filepath.Join(c.rootAbs, clean)
}
