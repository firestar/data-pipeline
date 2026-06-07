// Package blobstore abstracts the content-addressed object store. The agent
// uploads bytes under blob/{hash} and downloads them by hash on the peer.
// A backend implementation must be idempotent: PutIfAbsent on the same hash
// is a no-op, and Get must return the exact bytes that were uploaded.
package blobstore

import (
	"context"
	"errors"
	"io"
)

// ErrNotFound is returned by Get/Head when the requested hash isn't present.
var ErrNotFound = errors.New("blob not found")

// Store is the contract. Hash is the hex content hash (e.g. BLAKE3).
type Store interface {
	// PutIfAbsent stores the bytes from r under hash. If the blob is already
	// present and same-size, it returns (true, nil) without reading r.
	// On a fresh write it returns (false, nil). Any error is non-nil.
	PutIfAbsent(ctx context.Context, hash string, size int64, r io.Reader) (existed bool, err error)

	// Get returns a streaming reader for the blob under hash. The caller must
	// close it.
	Get(ctx context.Context, hash string) (io.ReadCloser, int64, error)

	// Head returns the blob size without transferring bytes.
	Head(ctx context.Context, hash string) (int64, error)

	// Close releases backend resources (if any).
	Close() error
}

// Key returns the canonical object key for a hash.
func Key(hash string) string { return "blob/" + hash }
