package pipeline

import (
	"bytes"
	"context"
	"io"
	"log"
	"os"
	"path/filepath"
	"testing"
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

// silentLogger discards all output so test runs are clean. Set
// FS_AGENT_TEST_VERBOSE=1 to mirror to stderr for debugging.
func silentLogger() *log.Logger {
	if os.Getenv("FS_AGENT_TEST_VERBOSE") != "" {
		return log.New(os.Stderr, "[test] ", log.LstdFlags|log.Lmicroseconds)
	}
	return log.New(io.Discard, "", 0)
}

type harness struct {
	t       *testing.T
	tmpDir  string
	rootA   string
	rootB   string
	stateA  string
	stateB  string
	bus     *bus.Memory
	blob    *blobstore.Memory
	manA    *manifest.Store
	manB    *manifest.Store
	seqA    *sequence.Counter
	seqB    *sequence.Counter
	prodA   *Producer
	consB   *Consumer

	evCh      chan watcher.Event
	prodDone  chan struct{}
	consBDone chan error
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	tmp := t.TempDir()
	rootA := filepath.Join(tmp, "a", "data")
	rootB := filepath.Join(tmp, "b", "data")
	stateA := filepath.Join(tmp, "a", "state")
	stateB := filepath.Join(tmp, "b", "state")

	for _, d := range []string{rootA, rootB, stateA, stateB} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	manA, err := manifest.Open(filepath.Join(stateA, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	manB, err := manifest.Open(filepath.Join(stateB, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	seqA, err := sequence.Open(filepath.Join(stateA, "seq.json"))
	if err != nil {
		t.Fatal(err)
	}
	seqB, err := sequence.Open(filepath.Join(stateB, "seq.json"))
	if err != nil {
		t.Fatal(err)
	}

	memBus := bus.NewMemory()
	memBlob := blobstore.NewMemory()

	prodA, err := NewProducer(ProducerConfig{
		Origin:   "node-a",
		Root:     rootA,
		Blob:     memBlob,
		Bus:      memBus,
		Manifest: manA,
		Seq:      seqA,
		Logger:   silentLogger(),
		Debounce: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	consB, err := NewConsumer(ConsumerConfig{
		Origin:   "node-b",
		Root:     rootB,
		Group:    "test-b",
		Bus:      memBus,
		Blob:     memBlob,
		Manifest: manB,
		Logger:   silentLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}

	return &harness{
		t: t, tmpDir: tmp,
		rootA: rootA, rootB: rootB,
		stateA: stateA, stateB: stateB,
		bus: memBus, blob: memBlob,
		manA: manA, manB: manB,
		seqA: seqA, seqB: seqB,
		prodA: prodA, consB: consB,
	}
}

func (h *harness) start(ctx context.Context) {
	h.evCh = make(chan watcher.Event, 64)
	h.prodDone = make(chan struct{})
	h.consBDone = make(chan error, 1)
	go func() {
		h.prodA.Run(ctx, h.evCh)
		close(h.prodDone)
	}()
	go func() {
		h.consBDone <- h.consB.Run(ctx)
	}()
}

func (h *harness) stop() {
	// Producer exits when evCh closes; consumer needs its ctx cancelled
	// (done by the test's `defer cancel()`) to stop. Wait for both.
	close(h.evCh)
	<-h.prodDone
	select {
	case <-h.consBDone:
	case <-time.After(2 * time.Second):
		// give up rather than hang the test — caller already failed
	}
}

func (h *harness) waitForPath(rel string, want []byte) {
	h.t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	abs := filepath.Join(h.rootB, rel)
	for time.Now().Before(deadline) {
		b, err := os.ReadFile(abs)
		if err == nil && bytes.Equal(b, want) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	got, err := os.ReadFile(abs)
	h.t.Fatalf("waitForPath %s: got=%q err=%v want=%q", rel, got, err, want)
}

func (h *harness) waitForAbsent(rel string) {
	h.t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	abs := filepath.Join(h.rootB, rel)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(abs); os.IsNotExist(err) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	h.t.Fatalf("waitForAbsent %s: file still present", rel)
}

// drivePath sends a synthetic watcher event into the producer's channel.
// We avoid the real fsnotify watcher in unit tests so they are deterministic.
func (h *harness) drivePath(rel string, op watcher.Op, oldRel string) {
	h.t.Helper()
	abs := filepath.Join(h.rootA, rel)
	ev := watcher.Event{Op: op, Path: abs}
	if oldRel != "" {
		ev.OldPath = filepath.Join(h.rootA, oldRel)
	}
	h.evCh <- ev
}

// writeFile creates / overwrites a file under rootA and returns its bytes.
func (h *harness) writeFile(rel string, content []byte) {
	h.t.Helper()
	abs := filepath.Join(h.rootA, rel)
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		h.t.Fatal(err)
	}
	if err := os.WriteFile(abs, content, 0o644); err != nil {
		h.t.Fatal(err)
	}
}

func TestCreatePropagates(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.start(ctx)
	defer h.stop()

	content := []byte("hello pipeline")
	h.writeFile("greeting.txt", content)
	h.drivePath("greeting.txt", watcher.OpCreate, "")

	h.waitForPath("greeting.txt", content)
}

func TestModifyPropagates(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.start(ctx)
	defer h.stop()

	h.writeFile("note.txt", []byte("v1"))
	h.drivePath("note.txt", watcher.OpCreate, "")
	h.waitForPath("note.txt", []byte("v1"))

	h.writeFile("note.txt", []byte("v2 — much longer payload"))
	h.drivePath("note.txt", watcher.OpModify, "")
	h.waitForPath("note.txt", []byte("v2 — much longer payload"))
}

func TestDeletePropagates(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.start(ctx)
	defer h.stop()

	h.writeFile("doomed.bin", []byte("rip"))
	h.drivePath("doomed.bin", watcher.OpCreate, "")
	h.waitForPath("doomed.bin", []byte("rip"))

	if err := os.Remove(filepath.Join(h.rootA, "doomed.bin")); err != nil {
		t.Fatal(err)
	}
	h.drivePath("doomed.bin", watcher.OpDelete, "")
	h.waitForAbsent("doomed.bin")
}

func TestRenamePropagates(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.start(ctx)
	defer h.stop()

	h.writeFile("first.txt", []byte("contents"))
	h.drivePath("first.txt", watcher.OpCreate, "")
	h.waitForPath("first.txt", []byte("contents"))

	if err := os.Rename(filepath.Join(h.rootA, "first.txt"), filepath.Join(h.rootA, "second.txt")); err != nil {
		t.Fatal(err)
	}
	h.drivePath("second.txt", watcher.OpRename, "first.txt")

	h.waitForPath("second.txt", []byte("contents"))
	h.waitForAbsent("first.txt")
}

func TestDedupSkipsReupload(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.start(ctx)
	defer h.stop()

	content := []byte("dedup-me")
	h.writeFile("one/a.bin", content)
	h.drivePath("one/a.bin", watcher.OpCreate, "")
	h.waitForPath("one/a.bin", content)

	h.writeFile("two/b.bin", content)
	h.drivePath("two/b.bin", watcher.OpCreate, "")
	h.waitForPath("two/b.bin", content)

	// Only one blob should have been stored even though there are two paths.
	if got, err := h.blob.Head(ctx, hashOf(content)); err != nil || got != int64(len(content)) {
		t.Fatalf("expected single shared blob, err=%v size=%d", err, got)
	}
}

func TestStaleReplayIgnored(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.start(ctx)
	defer h.stop()

	h.writeFile("seq.txt", []byte("apple"))
	h.drivePath("seq.txt", watcher.OpCreate, "")
	h.waitForPath("seq.txt", []byte("apple"))

	h.writeFile("seq.txt", []byte("banana"))
	h.drivePath("seq.txt", watcher.OpModify, "")
	h.waitForPath("seq.txt", []byte("banana"))

	// Replay an older event from origin-a; consumer should drop it.
	staleHash := hashOf([]byte("apple"))
	_, _ = h.blob.PutIfAbsent(ctx, staleHash, int64(len("apple")), bytes.NewReader([]byte("apple")))
	stale := &events.FSEvent{
		Schema:  events.SchemaVersion,
		EventID: uuid.NewString(),
		Origin:  "node-a",
		Seq:     1, // stale
		Op:      events.OpModify,
		Path:    "seq.txt",
		Hash:    staleHash,
		Size:    int64(len("apple")),
		Mode:    0o644,
	}
	if err := h.bus.Publish(ctx, stale); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)

	got, err := os.ReadFile(filepath.Join(h.rootB, "seq.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, []byte("banana")) {
		t.Fatalf("stale replay corrupted state: %q", got)
	}
}

func TestSelfEchoSuppressed(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.start(ctx)
	defer h.stop()

	// A second consumer running as node-a (same origin as producer) — should
	// ignore every event the local producer emits.
	echoDir := filepath.Join(h.tmpDir, "echo-dest")
	if err := os.MkdirAll(echoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	echoMan, _ := manifest.Open(filepath.Join(h.tmpDir, "echo-man.json"))
	consA, err := NewConsumer(ConsumerConfig{
		Origin:   "node-a",
		Root:     echoDir,
		Group:    "test-a",
		Bus:      h.bus,
		Blob:     h.blob,
		Manifest: echoMan,
		Logger:   silentLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- consA.Run(ctx) }()

	h.writeFile("echo.txt", []byte("blah"))
	h.drivePath("echo.txt", watcher.OpCreate, "")

	// give consumer time to (not) act
	time.Sleep(200 * time.Millisecond)

	// File should NOT have been applied to echoDir — same origin filter.
	if _, err := os.Stat(filepath.Join(echoDir, "echo.txt")); err == nil {
		t.Fatal("self-origin event was applied locally; expected suppression")
	}
	cancel()
	<-done
}

func TestBootstrapPopulatesEmptyTree(t *testing.T) {
	tmp := t.TempDir()
	rootA := filepath.Join(tmp, "a")
	rootB := filepath.Join(tmp, "b")
	stateA := filepath.Join(tmp, "stA")
	stateB := filepath.Join(tmp, "stB")
	for _, d := range []string{rootA, rootB, stateA, stateB} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	manA, _ := manifest.Open(filepath.Join(stateA, "m.json"))
	manB, _ := manifest.Open(filepath.Join(stateB, "m.json"))
	seqA, _ := sequence.Open(filepath.Join(stateA, "s.json"))
	memBus := bus.NewMemory()
	memBlob := blobstore.NewMemory()

	prodA, err := NewProducer(ProducerConfig{
		Origin: "node-a", Root: rootA,
		Blob: memBlob, Bus: memBus,
		Manifest: manA, Seq: seqA,
		Logger:   silentLogger(),
		Debounce: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Populate a few files on A.
	files := []struct {
		rel  string
		body string
	}{
		{"alpha.txt", "a"},
		{"sub/beta.txt", "bb"},
		{"sub/deeper/gamma.txt", "ccc"},
	}
	for _, f := range files {
		abs := filepath.Join(rootA, f.rel)
		if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(abs, []byte(f.body), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	evCh := make(chan watcher.Event, 8)
	prodDone := make(chan struct{})
	go func() {
		prodA.Run(ctx, evCh)
		close(prodDone)
	}()

	for _, f := range files {
		evCh <- watcher.Event{Op: watcher.OpCreate, Path: filepath.Join(rootA, f.rel)}
	}

	// Wait for the manifest to reflect all three files (producer debounces).
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if snap, _ := memBus.ReadManifest(ctx); len(snap) >= len(files) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Now bootstrap B from the manifest stream.
	if err := Bootstrap(ctx, BootstrapConfig{
		Origin:   "node-b",
		Root:     rootB,
		Bus:      memBus,
		Blob:     memBlob,
		Manifest: manB,
		Workers:  4,
		Logger:   silentLogger(),
	}); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}

	for _, f := range files {
		got, err := os.ReadFile(filepath.Join(rootB, f.rel))
		if err != nil {
			t.Fatalf("bootstrap missed %s: %v", f.rel, err)
		}
		if string(got) != f.body {
			t.Fatalf("bootstrap wrong bytes for %s: %q", f.rel, got)
		}
	}

	close(evCh)
	<-prodDone
}

func hashOf(b []byte) string {
	return hasher.SumBytes(b)
}
