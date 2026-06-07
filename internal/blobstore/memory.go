package blobstore

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
)

// Memory is an in-process Store for unit tests.
type Memory struct {
	mu    sync.Mutex
	blobs map[string][]byte
}

// NewMemory returns a fresh in-memory blob store.
func NewMemory() *Memory {
	return &Memory{blobs: map[string][]byte{}}
}

// PutIfAbsent stores the bytes under hash, returning existed=true if already
// present.
func (m *Memory) PutIfAbsent(_ context.Context, hash string, size int64, r io.Reader) (bool, error) {
	m.mu.Lock()
	if _, ok := m.blobs[hash]; ok {
		m.mu.Unlock()
		// Drain r so the producer side isn't surprised.
		_, _ = io.Copy(io.Discard, r)
		return true, nil
	}
	m.mu.Unlock()

	buf := bytes.NewBuffer(make([]byte, 0, size))
	if _, err := io.Copy(buf, r); err != nil {
		return false, fmt.Errorf("memory blobstore copy: %w", err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.blobs[hash]; ok {
		return true, nil
	}
	m.blobs[hash] = buf.Bytes()
	return false, nil
}

// Get returns a reader for the blob.
func (m *Memory) Get(_ context.Context, hash string) (io.ReadCloser, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.blobs[hash]
	if !ok {
		return nil, 0, ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(b)), int64(len(b)), nil
}

// Head reports the blob size.
func (m *Memory) Head(_ context.Context, hash string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.blobs[hash]
	if !ok {
		return 0, ErrNotFound
	}
	return int64(len(b)), nil
}

// Close is a no-op.
func (m *Memory) Close() error { return nil }
