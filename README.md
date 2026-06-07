# datapipes — CDN-style filesystem sync

A two-process pipeline that keeps a folder tree byte-identical across a fleet
of servers. Each server runs an **`fs-agent`** that:

1. Watches one or more local roots with kernel FS events (fsnotify today,
   fanotify upgrade slot exposed).
2. Hashes (BLAKE3) and uploads file bytes to an S3-compatible content
   store under `blob/{hash}`.
3. Publishes the change as an event onto a Kafka-API log (Redpanda by
   default) — `fs.events.v1` plus a log-compacted `fs.manifest.v1`.
4. Consumes peer events from the same log, fetches the bytes by hash,
   verifies the digest, and atomically renames them into place.

Architecture follows the project's
[Synthesis report](reports/2026-06-07/synthesis_-recommended-architecture-for-the-cdn-sync-system.md):
*Kafka metadata + object-store content plane, on Redpanda, with kernel-FS
listener agents on every server.*

## Quick start (2-server local demo)

You need Docker + `docker compose`. From the repo root:

```bash
cd deploy
docker compose up -d --build
```

This starts:

- `dp-redpanda` — single-node Redpanda, exposes Kafka API on `:9092`
- `dp-minio` — single-node MinIO (S3-compatible), exposes API on `:9000` and
  the console on `:9001` (`minio` / `minio12345`)
- `dp-agent-a` — fs-agent watching `./deploy/demo/a/data` as `node-a`
- `dp-agent-b` — fs-agent watching `./deploy/demo/b/data` as `node-b`

A short-lived `redpanda-bootstrap` container creates the two topics with
the correct settings (`fs.events.v1` plain, `fs.manifest.v1` compacted).

Once both agents log `ready — watching /data`, run the demo:

```bash
./demo.sh
```

It exercises six scenarios (small create, 1 MB binary, modify, reverse-
direction create on B, delete, rename) and asserts that the bytes match
on both sides each time.

Tear down with:

```bash
docker compose down -v
```

## How the bytes flow

```
inotify/fsnotify ─►  fs-agent (producer side)
                        │
                        │  1. BLAKE3 hash the file
                        │  2. blobstore.PutIfAbsent("blob/{hash}", bytes)
                        │     (HEAD-checks first so duplicates are no-ops)
                        │  3. bus.Publish(fs.events.v1, FSEvent{...})
                        │     bus.Publish(fs.manifest.v1, path → ManifestEntry)
                        ▼
                  Redpanda / Kafka
                        │
              ┌─────────┴─────────┐
              ▼                   ▼
        fs-agent (B)         fs-agent (C)   ← consumer side
              │ 1. consume FSEvent from fs.events.v1
              │ 2. drop if local manifest already has Origin,Seq ≥
              │ 3. blob.Get("blob/{hash}"), stream through a BLAKE3 verifier
              │ 4. write to `<path>.tmp.NNN` + fsync
              │ 5. atomic rename into place
              │ 6. update local manifest, ack offset
              ▼
        local disk tree
```

### Correctness properties

| Property | How it's enforced |
|---|---|
| **No half-written files visible** | Writes go to `.tmp` + `fsync` + atomic `rename` |
| **Idempotent on replay** | Per-`(origin, path)` `Seq` check in the consumer drops stale events |
| **Byte integrity end-to-end** | BLAKE3 hash is the blob key; consumer re-hashes during download and rejects mismatches |
| **Dedup across paths** | `HeadObject` short-circuit before re-upload; consumer skips download if local file already has the right hash |
| **Self-echo suppressed** | Consumer drops events whose `Origin == own origin` |
| **Cold-start a fresh server** | Bootstrap mode reads `fs.manifest.v1` from earliest, parallel-pulls missing blobs |
| **Watcher overflow recoverable** | Surfaced as `OpOverflow`; consumer triggers a subtree rescan (PoC: logged, full rescan TODO) |

## Layout

```
cmd/fs-agent/             single binary entry point
internal/
├── config/               YAML + env config
├── events/               on-the-wire FSEvent + ManifestEntry schema
├── manifest/             local JSON-backed (path → hash, origin, seq)
├── sequence/             monotonic per-origin counter persisted to disk
├── watcher/              FSWatcher interface + fsnotify backend
├── hasher/               BLAKE3 helpers (Sum, TeeWriter)
├── blobstore/            interface + S3/MinIO backend + in-memory (tests)
├── bus/                  interface + franz-go Kafka backend + in-memory
└── pipeline/             producer, consumer, bootstrap glue
deploy/
├── Dockerfile            static fs-agent build
├── Dockerfile.test       build + go test target
├── docker-compose.yml    Redpanda + MinIO + agent-a + agent-b
├── demo.sh               end-to-end scenario script
└── demo/                 host-side mount points for the agent volumes
```

## Configuration

The agent accepts either a YAML file (`-config /path/to/agent.yaml`) or
environment variables (`-env`). The compose file uses env variables:

| Env var | Default | Purpose |
|---|---|---|
| `FS_AGENT_ORIGIN` | *(required)* | This server's unique identity |
| `FS_AGENT_ROOTS` | *(required)* | Comma-separated list of watched roots |
| `FS_AGENT_STATE_DIR` | `/var/lib/fs-agent` | Persistent state (manifest + seq) |
| `FS_AGENT_DEBOUNCE` | `300ms` | Per-path quiescence window before hashing |
| `FS_AGENT_MAX_INFLIGHT` | `8` | Bound on concurrent uploads |
| `FS_AGENT_EXCLUDE` | `` | Comma-separated path substrings to ignore |
| `FS_AGENT_BUS_KIND` | `kafka` | `kafka` or `memory` |
| `FS_AGENT_BUS_BROKERS` | `` | Comma-separated brokers, e.g. `redpanda:9092` |
| `FS_AGENT_BUS_EVENTS_TOPIC` | `fs.events.v1` | |
| `FS_AGENT_BUS_MANIFEST_TOPIC` | `fs.manifest.v1` | |
| `FS_AGENT_BUS_GROUP` | `fs-agent-${origin}` | Kafka consumer group |
| `FS_AGENT_BLOB_KIND` | `s3` | `s3` or `memory` |
| `FS_AGENT_BLOB_ENDPOINT` | `` | e.g. `minio:9000` |
| `FS_AGENT_BLOB_ACCESS_KEY` / `_SECRET_KEY` | `` | S3 credentials |
| `FS_AGENT_BLOB_BUCKET` | `fs-blobs` | |
| `FS_AGENT_BLOB_SSL` | `false` | |
| `FS_AGENT_BOOTSTRAP` | `true` | Pull current state from manifest on empty root |

## Tests

Unit tests (no external services required):

```bash
docker run --rm -v "$(pwd):/src" -w /src golang:1.22-alpine \
  sh -c "go test -count=1 -timeout=60s ./..."
```

Race-detector run (needs the glibc image because `-race` requires cgo):

```bash
docker run --rm -v "$(pwd):/src" -w /src -e CGO_ENABLED=1 golang:1.22 \
  sh -c "go test -race -count=1 -timeout=120s ./..."
```

Integration tests sit behind the `integration` build tag — they require
the compose stack to be up and drive the host-side volume mounts:

```bash
cd deploy && docker compose up -d --build       # one-time setup
docker run --rm -v "$(pwd)/..:/src" -w /src golang:1.22-alpine \
  sh -c "go test -tags=integration -count=1 -timeout=120s ./tests/integration/"
```

A scenario-style smoke run is in `deploy/demo.sh` — it requires the
compose stack to be up and exercises six end-to-end scenarios. Exit code
0 means every scenario passed.

## Known limits (intentional PoC scope)

These match the synthesis-report's "non-goals for the PoC". File them
under future work, not bugs:

- **No fanotify backend yet.** fsnotify covers macOS dev and modern Linux;
  the recommended Linux production path is fanotify + `FAN_REPORT_DFID_NAME`.
- **Rename stitching is best-effort.** A `mv` inside a watched tree may
  produce a (delete, create) pair on Linux instead of a single
  `OpRename`. Dedup catches the byte cost; end state is still correct.
- **No watcher overflow rescan loop.** `OpOverflow` is logged but the
  subtree rescan is a TODO. The watcher does re-arm on directory create.
- **No GC of orphaned blobs.** Blobs accumulate forever; production needs
  a refcounting sweep keyed off the manifest topic.
- **Manifest is JSON-on-disk.** Fine up to ~100k paths. Swap to sqlite
  before that ceiling.
- **Single watched root per agent.** Config accepts a list; the wiring
  in `cmd/fs-agent` currently uses `Roots[0]`.
- **No GDPR-style cryptographic erase.** Content-addressed immutable
  blobs make this harder; the manifest-driven GC is the path forward
  (synthesis §3.8).
