// Package bus abstracts the log-structured backbone the agent uses to fan
// out events. The reference backend is Kafka-compatible (Redpanda); an
// in-memory backend exists for unit tests.
//
// Two logical streams:
//   - Events:   ordered per path, partitioned by path hash. Source of truth
//               for what changed.
//   - Manifest: log-compacted, key = path, value = ManifestEntry JSON.
//               Source of truth for "current state per path" — used for
//               bootstrap.
//
// The bus is not aware of file contents — those live in the blobstore.
package bus

import (
	"context"

	"github.com/datapipes/fs-agent/internal/events"
)

// Bus is the backbone contract.
type Bus interface {
	// Publish appends an event to the events stream and upserts the
	// corresponding manifest entry. Deletes publish a tombstone on the
	// manifest topic.
	Publish(ctx context.Context, ev *events.FSEvent) error

	// Subscribe returns a channel of received events. The cancel func stops
	// the consumer. Events not from `excludeOrigin` are emitted; events from
	// that origin are silently consumed (so a producer can also be a
	// consumer of the same topic without echoing itself).
	Subscribe(ctx context.Context, group, excludeOrigin string) (<-chan Delivery, error)

	// ReadManifest scans the compacted manifest topic from earliest to end-
	// of-log, returning the current snapshot keyed by path. Used at bootstrap.
	ReadManifest(ctx context.Context) (map[string]events.ManifestEntry, error)

	// Close releases connection resources.
	Close() error
}

// Delivery wraps a received event with an Ack hook the consumer calls after
// it has durably applied the change. The bus implementation MUST NOT
// commit offsets until Ack is called.
type Delivery struct {
	Event *events.FSEvent
	Ack   func() error
}
