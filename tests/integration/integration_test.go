//go:build integration

// Integration test that drives the live docker-compose stack via the
// agent volumes mounted at deploy/demo/a/data and deploy/demo/b/data.
//
// Run with:
//   cd deploy && docker compose up -d --build
//   go test -tags=integration ./tests/integration
//
// This test deliberately does NOT spin up its own compose stack — that
// machinery belongs in CI scripts and would couple the test runner to
// docker. The smoke version (deploy/demo.sh) does the same.
package integration_test

import (
	"bytes"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func aDir(t *testing.T) string {
	t.Helper()
	return findDemoDir(t, "a")
}

func bDir(t *testing.T) string {
	t.Helper()
	return findDemoDir(t, "b")
}

func findDemoDir(t *testing.T, side string) string {
	t.Helper()
	// Walk up from CWD looking for deploy/demo/<side>/data.
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		candidate := filepath.Join(dir, "deploy", "demo", side, "data")
		if st, err := os.Stat(candidate); err == nil && st.IsDir() {
			return candidate
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	t.Fatalf("could not find deploy/demo/%s/data — is the compose stack up?", side)
	return ""
}

func waitForBytes(t *testing.T, path string, want []byte, dur time.Duration) {
	t.Helper()
	deadline := time.Now().Add(dur)
	for time.Now().Before(deadline) {
		got, err := os.ReadFile(path)
		if err == nil && bytes.Equal(got, want) {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s == %d bytes", path, len(want))
}

func waitForGone(t *testing.T, path string, dur time.Duration) {
	t.Helper()
	deadline := time.Now().Add(dur)
	for time.Now().Before(deadline) {
		_, err := os.Stat(path)
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s to be deleted", path)
}

func TestIntegrationCreateModifyDeleteRoundTrip(t *testing.T) {
	a, b := aDir(t), bDir(t)

	// Create on A → expect on B.
	payload := []byte("integration: " + time.Now().Format(time.RFC3339Nano))
	apath := filepath.Join(a, "intg-1.txt")
	if err := os.WriteFile(apath, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(apath) })

	waitForBytes(t, filepath.Join(b, "intg-1.txt"), payload, 15*time.Second)

	// Modify on A → expect on B.
	payload2 := append(payload, []byte("\nupdated")...)
	if err := os.WriteFile(apath, payload2, 0o644); err != nil {
		t.Fatal(err)
	}
	waitForBytes(t, filepath.Join(b, "intg-1.txt"), payload2, 15*time.Second)

	// Delete on A → expect gone on B.
	if err := os.Remove(apath); err != nil {
		t.Fatal(err)
	}
	waitForGone(t, filepath.Join(b, "intg-1.txt"), 15*time.Second)
}

func TestIntegrationReverseDirection(t *testing.T) {
	a, b := aDir(t), bDir(t)
	payload := []byte("from B at " + time.Now().Format(time.RFC3339Nano))
	bpath := filepath.Join(b, "intg-reverse.txt")
	if err := os.WriteFile(bpath, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(bpath) })

	waitForBytes(t, filepath.Join(a, "intg-reverse.txt"), payload, 15*time.Second)
}

func TestIntegrationBinaryPayload(t *testing.T) {
	a, b := aDir(t), bDir(t)
	buf := make([]byte, 1<<20) // 1 MiB
	if _, err := rand.Read(buf); err != nil {
		t.Fatal(err)
	}
	apath := filepath.Join(a, "intg-blob.bin")
	if err := os.WriteFile(apath, buf, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(apath) })

	waitForBytes(t, filepath.Join(b, "intg-blob.bin"), buf, 30*time.Second)
}
