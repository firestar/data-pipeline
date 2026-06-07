package bus

import (
	"context"
	"sync"

	"github.com/datapipes/fs-agent/internal/events"
)

// Memory is a single-process in-memory bus used by unit tests. Every
// subscriber sees every event in publication order, except events whose
// Origin matches the subscriber's excludeOrigin.
type Memory struct {
	mu          sync.Mutex
	subscribers []*memSub
	manifest    map[string]events.ManifestEntry
}

type memSub struct {
	ch            chan Delivery
	excludeOrigin string
}

// NewMemory returns a fresh in-memory bus.
func NewMemory() *Memory {
	return &Memory{manifest: map[string]events.ManifestEntry{}}
}

// Publish broadcasts to every subscriber and updates the manifest snapshot.
func (m *Memory) Publish(_ context.Context, ev *events.FSEvent) error {
	if err := ev.Validate(); err != nil {
		return err
	}

	m.mu.Lock()
	switch ev.Op {
	case events.OpDelete:
		delete(m.manifest, ev.Path)
	case events.OpRename:
		if entry, ok := m.manifest[ev.OldPath]; ok {
			delete(m.manifest, ev.OldPath)
			entry.Origin = ev.Origin
			entry.Seq = ev.Seq
			m.manifest[ev.Path] = entry
		}
	default:
		m.manifest[ev.Path] = events.ManifestEntry{
			Schema: events.SchemaVersion,
			Origin: ev.Origin,
			Seq:    ev.Seq,
			Hash:   ev.Hash,
			Size:   ev.Size,
			Mode:   ev.Mode,
			IsDir:  ev.IsDir,
		}
	}
	subs := append([]*memSub(nil), m.subscribers...)
	m.mu.Unlock()

	for _, s := range subs {
		if s.excludeOrigin != "" && s.excludeOrigin == ev.Origin {
			continue
		}
		// Copy the event so subscribers can't mutate each other's view.
		evCopy := *ev
		delivery := Delivery{Event: &evCopy, Ack: func() error { return nil }}
		// Best-effort non-blocking send; tests size channels generously.
		s.ch <- delivery
	}
	return nil
}

// Subscribe returns a channel of every future Publish. The caller is
// expected to exit its read loop via ctx.Done — we deliberately do NOT
// close the channel from the cleanup goroutine, which would race with
// in-flight Publish sends.
func (m *Memory) Subscribe(ctx context.Context, _ string, excludeOrigin string) (<-chan Delivery, error) {
	sub := &memSub{ch: make(chan Delivery, 256), excludeOrigin: excludeOrigin}
	m.mu.Lock()
	m.subscribers = append(m.subscribers, sub)
	m.mu.Unlock()

	go func() {
		<-ctx.Done()
		m.mu.Lock()
		for i, s := range m.subscribers {
			if s == sub {
				m.subscribers = append(m.subscribers[:i], m.subscribers[i+1:]...)
				break
			}
		}
		m.mu.Unlock()
	}()

	return sub.ch, nil
}

// ReadManifest returns the current snapshot.
func (m *Memory) ReadManifest(_ context.Context) (map[string]events.ManifestEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]events.ManifestEntry, len(m.manifest))
	for k, v := range m.manifest {
		out[k] = v
	}
	return out, nil
}

// Close is a no-op.
func (m *Memory) Close() error { return nil }
