package blobstore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
)

func TestMemoryRoundTrip(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	data := []byte("blobby")
	existed, err := m.PutIfAbsent(ctx, "h1", int64(len(data)), bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if existed {
		t.Fatal("first put should not report existed")
	}

	existed, err = m.PutIfAbsent(ctx, "h1", int64(len(data)), bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if !existed {
		t.Fatal("second put should report existed")
	}

	rdr, sz, err := m.Get(ctx, "h1")
	if err != nil {
		t.Fatal(err)
	}
	if sz != int64(len(data)) {
		t.Fatalf("size %d != %d", sz, len(data))
	}
	got, _ := io.ReadAll(rdr)
	_ = rdr.Close()
	if !bytes.Equal(got, data) {
		t.Fatalf("data round-trip differs")
	}

	if _, err := m.Head(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}
