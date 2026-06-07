// Package sequence provides a monotonic origin-local sequence number, persisted
// across restarts. Every published event gets a fresh seq; peers use it to
// reject stale replays for the same (origin, path).
package sequence

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
)

// Counter is a thread-safe monotonic counter persisted to disk.
type Counter struct {
	path  string
	mu    sync.Mutex
	state atomic.Uint64
}

// Open loads (or creates) a counter backed by the given file. Returns the next
// available seq number; persisted_state + 1 on each Next().
func Open(path string) (*Counter, error) {
	c := &Counter{path: path}
	b, err := os.ReadFile(path)
	switch {
	case os.IsNotExist(err):
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, fmt.Errorf("mkdir for seq file: %w", err)
		}
		c.state.Store(0)
	case err != nil:
		return nil, fmt.Errorf("read seq file: %w", err)
	default:
		var v struct {
			Seq uint64 `json:"seq"`
		}
		if err := json.Unmarshal(b, &v); err != nil {
			return nil, fmt.Errorf("parse seq file: %w", err)
		}
		c.state.Store(v.Seq)
	}
	return c, nil
}

// Next returns the next sequence number and persists it.
func (c *Counter) Next() (uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	next := c.state.Load() + 1
	if err := c.writeLocked(next); err != nil {
		return 0, err
	}
	c.state.Store(next)
	return next, nil
}

// Current returns the highest sequence number returned so far.
func (c *Counter) Current() uint64 { return c.state.Load() }

func (c *Counter) writeLocked(seq uint64) error {
	b, err := json.Marshal(struct {
		Seq uint64 `json:"seq"`
	}{Seq: seq})
	if err != nil {
		return err
	}
	tmp := c.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return fmt.Errorf("write seq tmp: %w", err)
	}
	if err := os.Rename(tmp, c.path); err != nil {
		return fmt.Errorf("rename seq file: %w", err)
	}
	return nil
}
