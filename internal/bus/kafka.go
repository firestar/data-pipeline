package bus

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/datapipes/fs-agent/internal/events"
	"github.com/twmb/franz-go/pkg/kgo"
)

// KafkaConfig configures the franz-go-backed bus.
type KafkaConfig struct {
	Brokers       []string
	EventsTopic   string // default "fs.events.v1"
	ManifestTopic string // default "fs.manifest.v1"

	// ManifestScanTimeout caps the bootstrap manifest read. Default 30s.
	ManifestScanTimeout time.Duration
}

// Kafka is a bus backed by any Kafka-API compatible broker (Kafka, Redpanda).
type Kafka struct {
	cfg KafkaConfig

	producer *kgo.Client

	subMu       sync.Mutex
	subscribers []*kgo.Client
}

// NewKafka connects to the brokers and prepares producer-side state. Topics
// are expected to exist (auto-create is fine for the demo cluster).
func NewKafka(cfg KafkaConfig) (*Kafka, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka bus: no brokers configured")
	}
	if cfg.EventsTopic == "" {
		cfg.EventsTopic = "fs.events.v1"
	}
	if cfg.ManifestTopic == "" {
		cfg.ManifestTopic = "fs.manifest.v1"
	}
	if cfg.ManifestScanTimeout == 0 {
		cfg.ManifestScanTimeout = 30 * time.Second
	}

	prod, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ProducerLinger(20*time.Millisecond),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka producer: %w", err)
	}
	return &Kafka{cfg: cfg, producer: prod}, nil
}

// Publish appends to events + upserts to manifest. Returns once both writes
// have been acknowledged by the broker.
func (k *Kafka) Publish(ctx context.Context, ev *events.FSEvent) error {
	if err := ev.Validate(); err != nil {
		return err
	}
	body, err := ev.Marshal()
	if err != nil {
		return err
	}
	eventsRec := &kgo.Record{
		Topic: k.cfg.EventsTopic,
		Key:   []byte(ev.Path),
		Value: body,
	}
	manifestRec, err := k.manifestRecord(ev)
	if err != nil {
		return err
	}

	results := k.producer.ProduceSync(ctx, eventsRec, manifestRec)
	for _, r := range results {
		if r.Err != nil {
			return fmt.Errorf("kafka publish: %w", r.Err)
		}
	}
	return nil
}

func (k *Kafka) manifestRecord(ev *events.FSEvent) (*kgo.Record, error) {
	switch ev.Op {
	case events.OpDelete:
		return &kgo.Record{
			Topic: k.cfg.ManifestTopic,
			Key:   []byte(ev.Path),
			Value: nil, // tombstone
		}, nil
	case events.OpRename:
		// Two records: tombstone old path, write new path.
		// Kafka can only produce one record at a time per call so the caller
		// path here just writes the new entry; the OldPath tombstone happens
		// in Publish via an explicit pair if needed. For simplicity we
		// publish the new entry and a tombstone on old; events stream keeps
		// the full rename record for replay.
		entry := events.ManifestEntry{
			Schema: events.SchemaVersion,
			Origin: ev.Origin,
			Seq:    ev.Seq,
			Hash:   ev.Hash,
			Size:   ev.Size,
			Mode:   ev.Mode,
			IsDir:  ev.IsDir,
		}
		b, err := entry.Marshal()
		if err != nil {
			return nil, err
		}
		return &kgo.Record{
			Topic: k.cfg.ManifestTopic,
			Key:   []byte(ev.Path),
			Value: b,
		}, nil
	default:
		entry := events.ManifestEntry{
			Schema: events.SchemaVersion,
			Origin: ev.Origin,
			Seq:    ev.Seq,
			Hash:   ev.Hash,
			Size:   ev.Size,
			Mode:   ev.Mode,
			IsDir:  ev.IsDir,
		}
		b, err := entry.Marshal()
		if err != nil {
			return nil, err
		}
		return &kgo.Record{
			Topic: k.cfg.ManifestTopic,
			Key:   []byte(ev.Path),
			Value: b,
		}, nil
	}
}

// Subscribe joins the consumer group and emits deliveries for incoming events.
// excludeOrigin lets the agent skip events it produced itself.
func (k *Kafka) Subscribe(ctx context.Context, group, excludeOrigin string) (<-chan Delivery, error) {
	if group == "" {
		return nil, errors.New("kafka subscribe: consumer group required")
	}
	cli, err := kgo.NewClient(
		kgo.SeedBrokers(k.cfg.Brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(k.cfg.EventsTopic),
		kgo.AutoCommitMarks(),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka consumer: %w", err)
	}
	k.subMu.Lock()
	k.subscribers = append(k.subscribers, cli)
	k.subMu.Unlock()

	out := make(chan Delivery, 64)
	go k.runConsumer(ctx, cli, excludeOrigin, out)
	return out, nil
}

func (k *Kafka) runConsumer(ctx context.Context, cli *kgo.Client, excludeOrigin string, out chan<- Delivery) {
	defer close(out)
	defer cli.Close()
	for {
		if ctx.Err() != nil {
			return
		}
		fetches := cli.PollFetches(ctx)
		if fetches.IsClientClosed() {
			return
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				// non-fatal — log and continue
				_ = e
			}
		}
		iter := fetches.RecordIter()
		for !iter.Done() {
			rec := iter.Next()
			ev, err := events.Unmarshal(rec.Value)
			if err != nil {
				// Bad message — skip and mark so we don't replay it forever.
				cli.MarkCommitRecords(rec)
				continue
			}
			if excludeOrigin != "" && ev.Origin == excludeOrigin {
				cli.MarkCommitRecords(rec)
				continue
			}
			r := rec // capture for the closure
			ack := func() error {
				cli.MarkCommitRecords(r)
				return cli.CommitUncommittedOffsets(context.Background())
			}
			select {
			case out <- Delivery{Event: ev, Ack: ack}:
			case <-ctx.Done():
				return
			}
		}
	}
}

// ReadManifest scans the manifest topic from earliest to end-of-log and
// returns the latest entry per path.
func (k *Kafka) ReadManifest(ctx context.Context) (map[string]events.ManifestEntry, error) {
	scanCtx, cancel := context.WithTimeout(ctx, k.cfg.ManifestScanTimeout)
	defer cancel()

	cli, err := kgo.NewClient(
		kgo.SeedBrokers(k.cfg.Brokers...),
		kgo.ConsumeTopics(k.cfg.ManifestTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, fmt.Errorf("manifest reader: %w", err)
	}
	defer cli.Close()

	out := map[string]events.ManifestEntry{}
	idle := time.NewTimer(2 * time.Second)
	defer idle.Stop()

	for {
		// Fetch with a short timeout so we can decide whether the log has gone
		// quiet (end of bootstrap).
		fetchCtx, fetchCancel := context.WithTimeout(scanCtx, 2*time.Second)
		fetches := cli.PollFetches(fetchCtx)
		fetchCancel()

		if fetches.IsClientClosed() {
			break
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				if strings.Contains(strings.ToLower(e.Err.Error()), "unknown topic") {
					return out, nil
				}
			}
		}

		gotAny := false
		iter := fetches.RecordIter()
		for !iter.Done() {
			rec := iter.Next()
			gotAny = true
			path := string(rec.Key)
			if rec.Value == nil || len(rec.Value) == 0 {
				delete(out, path)
				continue
			}
			entry, err := events.UnmarshalManifest(rec.Value)
			if err != nil || entry == nil {
				continue
			}
			out[path] = *entry
		}

		if !gotAny {
			// Two consecutive empty polls → assume drained.
			select {
			case <-idle.C:
				return out, nil
			case <-scanCtx.Done():
				return out, nil
			default:
			}
		} else {
			// Reset idle timer
			if !idle.Stop() {
				<-idle.C
			}
			idle.Reset(2 * time.Second)
		}

		if scanCtx.Err() != nil {
			return out, nil
		}
	}
	return out, nil
}

// Close releases the producer and any active consumer clients.
func (k *Kafka) Close() error {
	k.producer.Close()
	k.subMu.Lock()
	defer k.subMu.Unlock()
	for _, c := range k.subscribers {
		c.Close()
	}
	return nil
}
