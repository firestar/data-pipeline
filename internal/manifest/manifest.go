// Package manifest stores the consumer's view of (path → hash, origin, seq).
// Used to (a) skip blob downloads when the local file already has the right
// hash and (b) drop replays whose seq is older than what we have applied.
//
// Persisted as JSON — adequate for the PoC. Replace with sqlite or a real
// embedded KV once we move beyond ~100k paths.
package manifest

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// Entry is the per-path state.
type Entry struct {
	Hash   string `json:"hash"`
	Size   int64  `json:"size"`
	Mode   uint32 `json:"mode"`
	Origin string `json:"origin"`
	Seq    uint64 `json:"seq"`
	IsDir  bool   `json:"is_dir,omitempty"`
}

// Store is the on-disk JSON manifest.
type Store struct {
	path    string
	mu      sync.Mutex
	entries map[string]Entry
}

// Open loads (or creates) a manifest from disk.
func Open(path string) (*Store, error) {
	s := &Store{path: path, entries: map[string]Entry{}}
	b, err := os.ReadFile(path)
	switch {
	case os.IsNotExist(err):
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, fmt.Errorf("mkdir manifest: %w", err)
		}
	case err != nil:
		return nil, fmt.Errorf("read manifest: %w", err)
	default:
		if len(b) > 0 {
			if err := json.Unmarshal(b, &s.entries); err != nil {
				return nil, fmt.Errorf("parse manifest: %w", err)
			}
		}
	}
	return s, nil
}

// Get returns the current entry for path (and whether it exists).
func (s *Store) Get(path string) (Entry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.entries[path]
	return e, ok
}

// Put writes the entry and persists the manifest atomically.
func (s *Store) Put(path string, e Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries[path] = e
	return s.flushLocked()
}

// Delete removes the entry and persists.
func (s *Store) Delete(path string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.entries, path)
	return s.flushLocked()
}

// Rename moves the entry from old → new, keeping its hash + seq.
func (s *Store) Rename(oldPath, newPath string, newSeq uint64, origin string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.entries[oldPath]
	if !ok {
		return errors.New("manifest: rename source not present")
	}
	e.Origin = origin
	e.Seq = newSeq
	delete(s.entries, oldPath)
	s.entries[newPath] = e
	return s.flushLocked()
}

// Snapshot returns a copy of every entry. Safe to range over without holding
// the lock.
func (s *Store) Snapshot() map[string]Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]Entry, len(s.entries))
	for k, v := range s.entries {
		out[k] = v
	}
	return out
}

func (s *Store) flushLocked() error {
	b, err := json.MarshalIndent(s.entries, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return fmt.Errorf("write manifest tmp: %w", err)
	}
	if err := os.Rename(tmp, s.path); err != nil {
		return fmt.Errorf("rename manifest: %w", err)
	}
	return nil
}
