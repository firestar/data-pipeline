package pipeline

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/datapipes/fs-agent/internal/blobstore"
	"github.com/datapipes/fs-agent/internal/bus"
	"github.com/datapipes/fs-agent/internal/events"
	"github.com/datapipes/fs-agent/internal/hasher"
	"github.com/datapipes/fs-agent/internal/manifest"
)

// BootstrapConfig wires the bootstrap pass.
type BootstrapConfig struct {
	Origin   string
	Root     string
	Bus      bus.Bus
	Blob     blobstore.Store
	Manifest *manifest.Store
	Workers  int
	Logger   *log.Logger
}

// Bootstrap fetches the compacted manifest from the bus and reconciles the
// local tree to match. Files we already have at the right hash are skipped;
// missing or out-of-date files are pulled from the blobstore. Local files
// that aren't in the remote manifest are left alone (this PoC is
// additive-only at bootstrap; aggressive deletion is out of scope).
func Bootstrap(ctx context.Context, cfg BootstrapConfig) error {
	if cfg.Workers <= 0 {
		cfg.Workers = 8
	}
	if cfg.Logger == nil {
		cfg.Logger = log.New(os.Stderr, "[bootstrap] ", log.LstdFlags|log.Lmicroseconds)
	}
	rootAbs, err := filepath.Abs(cfg.Root)
	if err != nil {
		return err
	}

	remote, err := cfg.Bus.ReadManifest(ctx)
	if err != nil {
		return fmt.Errorf("read manifest: %w", err)
	}
	cfg.Logger.Printf("remote manifest has %d entries", len(remote))

	type job struct {
		path  string
		entry events.ManifestEntry
	}
	jobs := make(chan job)
	var wg sync.WaitGroup
	for i := 0; i < cfg.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				if err := applyBootstrap(ctx, cfg, rootAbs, j.path, j.entry); err != nil {
					cfg.Logger.Printf("bootstrap %s: %v", j.path, err)
				}
			}
		}()
	}
	for path, entry := range remote {
		select {
		case jobs <- job{path: path, entry: entry}:
		case <-ctx.Done():
			close(jobs)
			wg.Wait()
			return ctx.Err()
		}
	}
	close(jobs)
	wg.Wait()
	return nil
}

func applyBootstrap(ctx context.Context, cfg BootstrapConfig, rootAbs, rel string, entry events.ManifestEntry) error {
	clean := strings.TrimPrefix(filepath.FromSlash(rel), string(os.PathSeparator))
	abs := filepath.Join(rootAbs, clean)

	if entry.IsDir {
		if err := os.MkdirAll(abs, os.FileMode(entry.Mode)|0o755); err != nil {
			return fmt.Errorf("mkdir: %w", err)
		}
		return cfg.Manifest.Put(rel, manifest.Entry{
			IsDir: true, Mode: entry.Mode, Origin: entry.Origin, Seq: entry.Seq,
		})
	}

	// Already correct locally → skip download.
	if existing, ok := cfg.Manifest.Get(rel); ok && existing.Hash == entry.Hash {
		return nil
	}
	if hash, size, err := hasher.SumFile(abs); err == nil && hash == entry.Hash {
		return cfg.Manifest.Put(rel, manifest.Entry{
			Hash: hash, Size: size, Mode: entry.Mode,
			Origin: entry.Origin, Seq: entry.Seq,
		})
	}

	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return fmt.Errorf("mkdir parent: %w", err)
	}
	rdr, _, err := cfg.Blob.Get(ctx, entry.Hash)
	if err != nil {
		return fmt.Errorf("blob get: %w", err)
	}
	defer rdr.Close()

	tmp, err := os.CreateTemp(filepath.Dir(abs), ".fs-agent-boot-*")
	if err != nil {
		return fmt.Errorf("tmp: %w", err)
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)

	tee := hasher.NewTeeWriter(tmp)
	if _, err := io.Copy(tee, rdr); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("copy: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if tee.Sum() != entry.Hash {
		return fmt.Errorf("bootstrap hash mismatch on %s", rel)
	}
	if entry.Mode != 0 {
		_ = os.Chmod(tmpPath, os.FileMode(entry.Mode))
	}
	if err := os.Rename(tmpPath, abs); err != nil {
		return fmt.Errorf("rename: %w", err)
	}
	cfg.Logger.Printf("bootstrap fetched %s hash=%s", rel, entry.Hash[:12])
	return cfg.Manifest.Put(rel, manifest.Entry{
		Hash: entry.Hash, Size: entry.Size, Mode: entry.Mode,
		Origin: entry.Origin, Seq: entry.Seq,
	})
}
