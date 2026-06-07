# Architecture: Kafka-as-Bus (Events + Content Payloads) — Analysis & Comparison

**Card:** 9d887ab3-91dc-4b7b-bb62-a2cc36b9f629
**Author session:** d073cfdf-57ba-4b24-9d40-b970df933b0b
**Date:** 2026-06-07

## TL;DR

Putting *both* filesystem events and file bytes through Kafka is operationally simple, gives a single source of truth, exactly-once-ish semantics, and trivial replay. It breaks down on cost and recovery time past ~1–2 TB/day of media or when cold-starting a new server from history. **For 10 servers / 1 TB/day it works but isn't the obvious winner** — the sibling Kafka-metadata+object-store architecture is cheaper and recovers faster; gossip/P2P is operationally lighter but harder to reason about. This card's design is the right baseline to compare *against*, and remains the right choice when (a) you cannot run a shared object store, (b) you need replay-from-broker as a hard durability requirement, or (c) you are below ~500 GB/day where simplicity dominates.

Per finding `78be0301` from the log-structured-replication card: **use Redpanda, not vanilla Kafka** — Kafka API compat preserves this design, single-binary ops, and tiered storage to S3 directly fixes the new-server bootstrap problem called out below.

---

## 1. Topic Design

### 1.1 Partition key = path hash, NOT content hash

Order matters *per file* (create → modify → modify → delete must apply in order on every peer). The partition key is therefore `hash(canonical_path)` (or `hash(tenant_id || canonical_path)` for multi-tenant), **not** content hash. Content-hash partitioning would scatter a single file's lifecycle across partitions and destroy ordering.

- Use `murmur3(canonical_path) % num_partitions` — cheap, well-distributed.
- Rename: a rename changes the canonical path and therefore the partition. Model as `delete(old_path) ⊕ create(new_path)` with a `rename_group_id` correlating them. Simpler than cross-partition routing; survives partial delivery (worst case: brief duplicate on disk, reconciled by anti-entropy).

### 1.2 Topic layout

| Topic | Purpose | Partitions | Retention |
|---|---|---|---|
| `fs.events.v1` | ~200 B metadata: `{op, path, size, content_hash, mtime, server_id, seq}` | 64–128 | 7d |
| `fs.content.v1` | 4–8 MB chunks keyed by `content_hash` | 64–128 | 24–48h hot |
| `fs.control.v1` | Compacted: tombstones, fleet membership, schema versions | 4 | infinite |

**Two topics, not one:** events are tiny (~200 B), chunks are 4–8 MB. Co-mingling wrecks the broker's segment-write pattern and forces metadata-only consumers to stream all bytes.

**Events keyed by path-hash (ordering); content keyed by content-hash (dedup).** Different invariants, different keys. Content is *deduped* across paths — two servers writing identical bytes share chunks.

### 1.3 Per-tenant vs per-path

Topic-per-tenant scales badly past ~1k tenants (broker metadata explosion). Single topic with `tenant_id` baked into the partition key is the default. Reserve dedicated topics only for tenants with their own ordering/retention SLAs.

---

## 2. Chunking

### 2.1 Chunk size

**4 MB fixed-size (8 MB if video-heavy).**

- Kafka's default `message.max.bytes` is 1 MB — you'll be raising this. Don't push past ~10 MB on the broker: replication latency and JVM GC suffer. Redpanda is more forgiving (thread-per-core, no JVM) but the broker-replication math is the same.
- Below 1 MB: per-message overhead dominates throughput for video files.
- Above 8 MB: producer batch buffering bottlenecks; a single corrupted/lost chunk wastes more bytes on retry.

### 2.2 Chunk record schema

```
key   = sha256(file_content)         // content-addressed; enables dedup
value = {
  content_hash:  bytes(32),
  chunk_index:   u32,
  chunk_total:   u32,
  chunk_bytes:   bytes,              // 4 MB raw
  chunk_hash:    bytes(32),          // per-chunk integrity
}
headers = {
  producer_server_id: ...,
  produced_at: ...,
}
```

Chunks are **content-addressed and immutable.** A peer that already has `content_hash=X` can skip every chunk for X. This is the dedup story.

### 2.3 Variable-size (rolling-hash / CDC) chunking?

Tempting for video, but: (a) most image/video changes are full-file replacements not in-place edits, so CDC dedup wins little; (b) CDC adds CPU on the producer; (c) reassembly with variable chunks is more error-prone. **Stick to fixed-size.** Revisit only if telemetry shows >30% partial-file mutations.

### 2.4 Compression

Set `compression.type=zstd` at the producer level.

- JPEG/PNG/MP4/H.264 are already entropy-coded — zstd gains ~0–3%.
- RAW images and lossless intermediates: 20–40%.

The real win is on the event topic (JSON/protobuf compresses 5–10x). Enable everywhere; CPU cost negligible vs network savings on metadata.

---

## 3. Backpressure & Throttling

A server hit by `rsync` of 100k images will fire 100k inotify events in seconds. Naive producers OOM or melt the broker.

### 3.1 Producer side

- **Bounded in-memory queue** between FS listener and Kafka producer. Block the listener when full — inotify has its own kernel queue; let it backpressure.
- **Coalesce events on the same path** within a ~250 ms window — last-writer-wins. *This is the single biggest throughput multiplier; without it you will saturate the broker on burst-y workloads.*
- Producer config:
  - `acks=all`, `enable.idempotence=true`
  - `max.in.flight.requests.per.connection=5`
  - `linger.ms=20`, `batch.size=1MB` (fat batches)
  - `compression.type=zstd`
  - `buffer.memory` sized to ~30s of peak throughput — a brief broker hiccup mustn't drop events.
- **Adaptive throttle:** monitor `record-queue-time-avg`; when it crosses threshold, widen coalescing 250 ms → 1 s. Logarithmic backoff. No fixed rate-limit (head-of-line blocking).

### 3.2 Broker side

- Partition count = ceil(peak_MB_per_s / 50). 10 × 100 MB/s peak → ~20, round to 64.
- `quota.producer.default` per server so one runaway agent can't starve the others.

### 3.3 inotify queue overflow

`fs.inotify.max_queued_events` default = 16384. Overflow → kernel emits `IN_Q_OVERFLOW` and **you lose the right to know what changed**. The agent MUST detect overflow and trigger a full directory rescan. Non-negotiable, same regardless of transport.

---

## 4. Idempotency & Dedup

Each peer maintains:

- `applied_events`: bounded LRU of `(server_id, seq)` — guards replay storms.
- `local_content`: content-addressed cache `content_hash → local_path(s)` — guards re-pulling identical bytes.

On event arrival:

1. If `(server_id, seq)` in `applied_events`, drop.
2. If target path's current content hashes to `event.content_hash`, drop (already in destination state).
3. Else: ensure all chunks of `content_hash` present (re-read `fs.content.v1` filtered by key if missing), reassemble, `write tmp + fsync + rename`.

### Atomic apply + loop prevention

Always `tmp + fsync + rename`. The peer's own inotify will then fire CREATE for the same path — agent MUST tag self-applied writes (xattr or in-memory `recently_written` set) so it doesn't re-emit. **Loop prevention is the #1 bug in this class of system.** Belt-and-braces: also drop on `producer_server_id == self`.

### Sequence numbers

Monotonic `seq` per `(server_id, partition)`. Peers detect gaps → targeted catch-up read from last good offset. Gives operators "lag in events" — more meaningful than Kafka consumer lag for this workload.

---

## 5. Failure Modes

| Failure | What happens | Mitigation |
|---|---|---|
| **Lagging consumer past retention** | 24h content retention burns the slow peer | Tiered storage (Redpanda → S3) extends to weeks. Else: anti-entropy scan vs healthy peer or object store. |
| **Full broker outage** | Producers buffer until `buffer.memory` exhausted, then drop | **Local persistent spool** on each agent — overflow in-memory queue to disk WAL, drain on recovery. *Real cost of Kafka-as-bus.* |
| **Partial-chunk delivery** | Producer sent chunks 1..N-1, crashed before N | (a) Producer transactions commit all chunks + manifest atomically; (b) peer with missing chunks polls with timeout, then re-requests by content-hash from a healthy peer, or refuses to apply (keep previous version on disk). |
| **Hot file blows broker storage** | 4 GB MP4 × N rewrites × RF=3 = 100 GB/day on broker | Per-tenant quotas; alert on top content-hash bytes; files >500 MB bypass via hybrid object-store path. |
| **Network partition** | Half the fleet diverges | Local WAL + sequence numbers let broker reorder on heal. Anti-entropy after heal catches drops. |
| **inotify overflow / agent restart** | Events lost from kernel | Mandatory: full tree-walk, hash, compare against `fs.control.v1` (compacted). Treat as cold-start. |
| **Schema evolution** | Old peer can't parse new event | Versioned topics (`v1`); Protobuf/Avro backward-compat; `fs.control.v1` carries current schema version. |

---

## 6. Throughput / Cost Ballpark (10 servers, 1 TB/day)

### Assumptions
- 10 servers, ~100 GB/day origin writes each.
- Avg file 5 MB (mix 500 KB images + 50 MB videos).
- ~12 MB/s sustained ingress per origin; fans out to 9 peers via broker.

### Network (headline cost)
- Producer → broker: **1 TB/day** (1x).
- Broker → 9 consumers: **9 TB/day**.
- AWS cross-AZ @ $0.01/GB: 9 TB × 30 = 270 TB/mo × $10 = **~$2,700/mo cross-AZ alone**, ignoring producer side. Cross-region 10x worse.
- *Sibling object-store architecture cuts this drastically — peers pull only what they don't already have, deduped at the bytes layer.*

### Broker storage
- 1 TB/day × RF=3 × 1d content retention = **3 TB hot**.
- Events at 7d: <10 GB.
- Tiered storage 30d cold → ~30 TB at S3 ≈ **$700/mo**.

### Broker compute
- Sustained ~100 MB/s in + ~900 MB/s out = 1 GB/s. 3-node Redpanda on `i4i.2xlarge` handles with headroom. **~$1,500/mo on-demand, ~$700 reserved.**

### Total: **$4,000–$6,000/mo** at AWS list, dominated by cross-AZ network.

### Where cost goes wrong
- 100 TB/day or 100 servers → cross-AZ alone is six figures/month. Must switch to object-store split.
- One 20 GB raw-video replicated to 9 peers = 540 GB on the bus ≈ $5 for one file. Pathological hot files justify size-based bypass.

---

## 7. Comparison vs Sibling Architectures

### vs Card `73854c77` — Kafka metadata + object-store content plane

| Dimension | Kafka-as-bus (this) | Metadata + object store |
|---|---|---|
| Operational pieces | 1 (broker) | 2 (broker + store) |
| Cold-start a new peer | Replay from broker (needs tiered storage, else fail) | Walk store, pull what's missing — **strictly better** |
| Network @ 1 TB/day | High (fan-out via broker) | Low (peers pull from store; store co-located per AZ) |
| Hot-file blast radius | Bus saturates | Bounded — peers pull on demand, rate-limit at store |
| Apply latency | ~100 ms (push) | ~500 ms (event → pull) |
| Strong ordering | Trivial (path partition) | Needs "blob committed" signal — event might arrive before bytes are flushed |
| Broker outage | Everything stops | New events stop, existing reads work |

**Verdict:** Object-store split wins on cost and recovery past ~500 GB/day or ~20 servers. Kafka-as-bus wins for simplicity at small scale and when you cannot operate a second system.

### vs Card `f7fea443` — P2P gossip / pull-based

| Dimension | Kafka-as-bus | Gossip/P2P |
|---|---|---|
| Infrastructure | Broker cluster | Zero |
| Debuggability | Excellent (central log) | Poor (distributed state) |
| Ordering | Strong per partition | Eventual; vector clocks or hash-tree anti-entropy |
| Scales to 100+ servers | Broker fan-out bottleneck | Yes (BitTorrent swarming amortizes hot files) |
| Failure modes | Well-understood Kafka modes | Membership/split-brain harder to test |
| Engineering cost | Moderate (Kafka tuning) | High (gossip + anti-entropy + swarming custom) |

**Verdict:** Gossip wins at 100+ servers or true edge deployments. Kafka-as-bus wins for fleets of 5–50 with central infra.

### vs Sibling finding `78be0301` — Log-structured backbone

That finding answers *which* broker; this card answers *how* to use it. They compose:

- **Adopt Redpanda** — Kafka API compat means every config and pattern above carries over unchanged.
- Redpanda's tiered storage **directly fixes** the new-peer-bootstrap-from-broker weakness in §5. With tiered storage to S3, the broker effectively becomes the object store too, blurring the line with the metadata+object-store card. *Natural convergence point: very large files might write straight to the tiered-storage bucket while events stay on the broker's hot path.*
- Pulsar's true tiered storage / geo-rep is a better fit if multi-region is day-one, but BookKeeper + ZooKeeper ops cost is real.
- NATS JetStream is out — no tiered storage means TB-scale bootstrap is broken.

---

## 8. Where Kafka-as-Bus Breaks

1. **>2 TB/day or >50 servers.** Broker fan-out network cost dominates. Switch to object-store plane.
2. **Multi-region deployments.** MirrorMaker / geo-rep doubles cost, adds 100s of ms. Object store with regional replicas is cheaper.
3. **Files >500 MB.** Single hot upload blows replication budget. Size-based bypass to object store + pointer event on Kafka = hybrid mode.
4. **Hard durability SLA with no shared storage.** *This is where Kafka-as-bus uniquely wins.* Broker is the durable medium, no second system needed.
5. **Millions of tiny files at high event rates.** Event topic dominates; prefer compacted topic with last-write-wins semantics rather than per-event stream.

---

## 9. Recommendation

For the stated workload (10 servers, ~1 TB/day media, images + videos):

1. **Build Kafka-as-bus as v1**, on Redpanda (per the streaming-backbone finding), with the hybrid escape hatch from §8.3 (size-based bypass to a side object store for files >500 MB). Simplest operational story with a graceful escape valve.
2. **Plan for v2 = object-store content plane** once you cross 2 TB/day or 30 servers. Agent code should have a pluggable "sink" abstraction so event-plane and content-plane can be re-pointed independently.
3. **Do not start with gossip/P2P** unless you have a hard "no central infra" constraint.

Biggest hidden costs: (a) cross-AZ network if the broker isn't carefully co-located, (b) the local persistent spool every agent needs, (c) loop-prevention on self-applied writes. Get these three right or none of the rest matters.

---

## Open Items / Validation

- Benchmark Redpanda with sustained 4–8 MB records at 10-producer × ~100 MB/s/producer concurrency — does thread-per-core hold up, or does single-writer-per-partition raft path bottleneck? (Asked sibling worker via direct message.)
- Confirm `fs.inotify.max_queued_events` tuning on target OS. Default 16384 too low for burst workloads; raise to 1M+ and budget memory accordingly.
- Decide Protobuf vs Avro for event schema before code is written. Recommend Protobuf; Avro if a schema registry is already in play.
