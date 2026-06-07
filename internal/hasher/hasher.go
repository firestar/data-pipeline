// Package hasher provides streaming BLAKE3 hashing helpers. The output is a
// lowercase hex string used as the content-addressed blob key.
package hasher

import (
	"encoding/hex"
	"fmt"
	"io"
	"os"

	"lukechampine.com/blake3"
)

// Sum returns the hex-encoded BLAKE3 sum of the bytes read from r and the
// total number of bytes consumed.
func Sum(r io.Reader) (string, int64, error) {
	h := blake3.New(32, nil)
	n, err := io.Copy(h, r)
	if err != nil {
		return "", 0, fmt.Errorf("hash copy: %w", err)
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// SumBytes hashes a byte slice. Convenience for small payloads.
func SumBytes(b []byte) string {
	h := blake3.New(32, nil)
	_, _ = h.Write(b)
	return hex.EncodeToString(h.Sum(nil))
}

// SumFile opens path and returns its hex BLAKE3 sum and size.
func SumFile(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, fmt.Errorf("open for hash: %w", err)
	}
	defer f.Close()
	return Sum(f)
}

// TeeWriter returns a writer that forwards every byte to dst while updating
// the embedded BLAKE3 hash. Call Sum() after closing dst to read the digest.
type TeeWriter struct {
	dst io.Writer
	h   *blake3.Hasher
	n   int64
}

// NewTeeWriter wraps dst so writes are also fed into a fresh BLAKE3 hasher.
func NewTeeWriter(dst io.Writer) *TeeWriter {
	return &TeeWriter{dst: dst, h: blake3.New(32, nil)}
}

// Write satisfies io.Writer; bytes go to dst and the hasher in lockstep.
func (t *TeeWriter) Write(p []byte) (int, error) {
	n, err := t.dst.Write(p)
	if n > 0 {
		_, _ = t.h.Write(p[:n])
		t.n += int64(n)
	}
	return n, err
}

// Sum returns the hex-encoded digest of everything written so far.
func (t *TeeWriter) Sum() string { return hex.EncodeToString(t.h.Sum(nil)) }

// Bytes returns the total number of bytes written so far.
func (t *TeeWriter) Bytes() int64 { return t.n }
