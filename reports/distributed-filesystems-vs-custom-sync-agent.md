# Distributed Filesystems vs Custom Sync Agent

**Card:** Architecture: Distributed filesystem (CephFS / JuiceFS / GlusterFS / SeaweedFS)
**Question:** Can we skip the inotify+Kafka+agent stack and let a distributed FS give every server the same view?

> Note: peckboard MCP token expired before this could be uploaded via `write_report`; persisting locally as a fallback.

## TL;DR

**A distributed FS is not a drop-in replacement** for what the project is actually trying to build — but one of them (SeaweedFS, or possibly JuiceFS with a relaxed requirement) is a defensible alternative. For the stated goal — every app server holds a full local copy of the tree and serves bytes off its own disk with zero network round-trip — only **GlusterFS replicated volumes** and **SeaweedFS with per-node replicas** preserve that property natively. CephFS and JuiceFS fundamentally don't: they give you a shared namespace with caching, not local-disk copies.

If the real requirement turns out to be "shared namespace with caching" rather than "true local fan-out," **JuiceFS** is the most operationally sane option and could obsolete the custom layer. If we stick with the original requirement, **build the sync agent**.

## What each option actually gives you

### CephFS
- POSIX FS layered on RADOS object store. Data sharded across OSDs.
- **Read locality: no.** A given file's objects live on whichever OSDs CRUSH placed them. Even with OSDs colocated on app servers, any given read may hit any node. Client-side page cache helps for hot files; cold reads are a network hop.
- **Writes:** strong consistency through MDS metadata cluster. Small-file metadata throughput bottlenecks on the MDS — well-documented pain point. Multi-MDS dynamic subtree partitioning exists but is fiddly to tune.
- **Ops:** by far the heaviest. Mons, MDSes, OSDs, managers, CRUSH map tuning, scrubbing, PG balancing. Realistic to run only if we have (or hire) Ceph operators. "Do we want to run Ceph?" — honestly, no, unless we already do.
- **Partition behavior:** CP. Loses availability under partition by design. Good for correctness, bad for "keep serving stale bytes while the metadata cluster heals."

### JuiceFS
- **Architecture:** metadata in Redis/TiKV/MySQL, data chunks (default 4 MiB) in S3-compatible object storage. Mounted via FUSE.
- **Read locality: no, but with a local cache.** Every node has a configurable local disk cache (`--cache-dir`, `--cache-size`). First read = S3 GET; subsequent reads from local disk at near-native speed. For a hot image/video catalog this works well; for cold reads it's an S3 round trip.
- **Writes:** small writes coalesced into chunks, async-flushed to S3. Atomic rename via metadata engine. Strong consistency on metadata. Large videos handled fine (chunked uploads, multipart).
- **Ops:** much lighter than Ceph. The hardest part is running the metadata engine HA (Redis Sentinel/Cluster, or TiKV). Object storage is someone else's problem.
- **Partition behavior:** depends on metadata backend. TiKV is CP; single-node Redis is a SPOF. Object reads keep working if the object store stays reachable; metadata mutations stop.
- **Crucial tradeoff:** you've added a hard dependency on S3 (or MinIO) plus a metadata cluster. The data plane is no longer "files on local disks I can `cp` if everything explodes."

### GlusterFS
- **Architecture:** bricks (directories on each server) glued into a volume. Replicated volumes keep N full copies, one per brick.
- **Read locality: yes** — with a replicated volume, every node hosts a full copy. Reads can be served from the local brick (Gluster's read-from-local-replica optimization is on by default).
- **Writes:** client-side replication — the FUSE client writes to all N replicas synchronously. Write throughput = single-replica throughput, but write amplification = N over the network. Heal operations are expensive when a node returns.
- **Small files:** historically Gluster's weakness. Lookups traverse the DHT; metadata ops are slow. Tunables (`negative-lookup-cache`, `md-cache`) help but don't fix it. For a workload heavy on small images, expect mediocre directory-listing and stat throughput.
- **Ops:** moderate. Simpler than Ceph, but split-brain and self-heal are real failure modes that require operator knowledge.
- **Industry signal:** Red Hat ended Red Hat Gluster Storage support in 2024. Community lives on but momentum has shifted to Ceph. Building new infra on Gluster in 2026 is a contrarian bet.
- **Partition behavior:** AP-ish in replicated mode; can split-brain, requires quorum or arbiter bricks to avoid it.

### SeaweedFS
- **Architecture:** volume servers store large bundle files (Haystack-style — purpose-built for many small files). A Filer adds POSIX-ish namespace with metadata in Redis / Postgres / TiKV / etc. Optional S3 API.
- **Read locality: yes, if configured for it.** Volume replication codes (e.g. `001`, `010`, `100`) place replicas on specific racks/datacenters/nodes. With a per-node replica policy and a local Filer mount, reads can be served locally.
- **Writes:** small-file throughput is the design point — significantly better than Gluster or CephFS for that workload. Large videos work fine (chunked, with chunk size tunable up to GB-scale).
- **Ops:** lighter than Ceph or Gluster. Single Go binary per role. Filer metadata store is the hardest part.
- **Partition behavior:** master is Raft-based (CP for placement decisions), but reads to existing replicas survive master loss.
- **Industry signal:** smaller community than Ceph, but actively developed and widely used. Less mature than Ceph for the "we got paged at 3am" scenario.

## Direct answers to the brief

### Does this obsolete the kernel-listener + Kafka design entirely, or complement it?

- **Obsoletes it:** if we pick GlusterFS replicated volumes or SeaweedFS with per-node replicas. The FS itself fans out writes; no inotify or Kafka needed because there's no "my local copy diverged from yours" problem.
- **Obsoletes it but changes the requirement:** if we pick JuiceFS or CephFS. There is no "local copy" anymore — there is a shared namespace with caching. We've changed what the app servers actually serve from.
- **Complements it:** not really useful. Running a distributed FS *and* a custom sync layer doubles operational burden for negative value. Pick one.

### Read locality

| Option | Local-disk reads? | Cold-read path |
|---|---|---|
| CephFS | No | Network → OSD |
| JuiceFS | Cache hit only | Network → S3 |
| GlusterFS (replicated) | Yes | Local brick |
| SeaweedFS (per-node replica) | Yes | Local volume |
| Custom Kafka+agent | Yes | Local disk (definitive copy) |

For an image/video serving fleet where every byte read goes over the public internet to an end user, paying a hidden intra-cluster network hop on every cache miss is a real cost. Only Gluster, SeaweedFS, and the custom approach give you "the bytes are right here, on this disk, full stop."

### Write throughput

- **Many small images:** SeaweedFS is the clear winner (its raison d'être). JuiceFS is fine because writes are buffered and coalesced. Gluster struggles. CephFS struggles unless MDS is well-tuned and well-resourced.
- **Large videos:** all four handle this acceptably; chunked/multipart writes are standard.
- **Mixed (the actual workload):** SeaweedFS and JuiceFS both handle it; Gluster and CephFS need tuning per workload mix.

### Operational complexity (rough ordering, lightest to heaviest)

1. **Custom Kafka+agent** (if Kafka/Redpanda is already a dependency you accept)
2. **JuiceFS** (if you accept S3 + Redis/TiKV)
3. **SeaweedFS**
4. **GlusterFS**
5. **CephFS** — significantly more than anything else on this list

### Failure / partition behavior

- **CephFS:** CP. Loses writes under partition cleanly. Good for correctness; the metadata cluster is the choke point.
- **JuiceFS:** consistency of the metadata engine. With TiKV: CP. With single Redis: SPOF. Object store availability is independent.
- **GlusterFS:** AP-ish, can split-brain without arbiter/quorum config. Heal storms after partition heal.
- **SeaweedFS:** Raft master is CP for placement; reads to existing replicas continue during partitions.
- **Custom Kafka+agent:** AP per-node — each agent keeps serving its local copy regardless of broker health; divergence is repaired when the broker comes back. Arguably the *best* partition behavior for a CDN-origin use case where serving stale-but-present bytes beats serving 404s.

### Cost vs Kafka+agent stack

The streaming-backbone worker is recommending Redpanda (Kafka-API compatible, single binary, tiered storage to S3 for bootstrap). That puts the custom-sync TCO at roughly:

- Redpanda cluster (3 nodes, or managed)
- Custom Go/Rust agent (~weeks of build, ongoing maintenance)
- S3 for cold-tier / bootstrap

Versus a distributed FS:

- **JuiceFS:** Redis/TiKV cluster + S3 + FUSE on every app server. No custom code. Likely cheaper in engineer-weeks; comparable or higher in cloud spend (S3 egress matters).
- **SeaweedFS:** master(s) + filer metadata store + volume servers + Filer mount on every app server. No custom code. Lowest cloud spend of the FS options (no S3 dependency).
- **GlusterFS:** bricks on every app server, no extra infra. Cheapest cloud spend; highest operational risk given project trajectory.
- **CephFS:** dedicated Ceph cluster (mons + mgrs + MDSes + OSDs). Highest infra and operator cost. Only justified if Ceph already runs in the org.

Honest comparison: a custom sync layer is ~2–6 weeks of engineering plus ongoing maintenance for a load-bearing piece of infra that nobody else maintains. A distributed FS is 0 engineering for the sync logic but ongoing operator burden for someone else's complicated system. Break-even depends on whether the team would rather debug Go code or debug Ceph/Gluster/SeaweedFS at 3am.

## Honest recommendation

**Build the custom sync agent**, *unless* one of these is true:

1. **The team already runs Ceph or JuiceFS in production.** Then reuse it. Don't add a new sync layer to a stack that already has a distributed FS.
2. **The "every server has a local copy" requirement is actually negotiable** and "shared namespace with local cache" would do. Then JuiceFS is the simplest path and obsoletes the custom layer entirely.
3. **The fleet is small (≤5 nodes) and the catalog is small (≤single-digit TB).** Then a GlusterFS replicated volume is the lazy answer and it works fine — operational risk is bounded at this scale.

Reasons the custom approach as stated in the brief is hard to beat:

- **Best partition behavior for a CDN origin:** every node keeps serving its local copy regardless of what's happening to brokers or metadata clusters.
- **No hidden network hops on read.** What you put on disk is what you serve. Cold reads behave exactly the same as hot reads.
- **Stack you already need anyway.** If Kafka/Redpanda is in the architecture for other reasons, the marginal cost of using it for file fan-out is small. Whereas adopting Ceph or JuiceFS is a whole new stack.
- **Composable.** Adding compression, dedup, content addressing, regional tiering, deletion tombstones, etc. is just code in your agent. With a distributed FS you live with what it gives you.

CephFS is the option I'd most actively argue against for this project. It's correct, it's powerful, and running it is a job. Don't take that job unless you're already doing it.

## What I'd want to confirm before locking in

- Is the requirement actually "local-disk read on every node" or "fast read on every node"? Answers shift the recommendation between custom-sync and JuiceFS.
- Fleet size and growth shape — 3 nodes vs 30 vs 300 changes the calculus.
- Does the org already operate Ceph, JuiceFS, or significant Kubernetes-with-Rook infrastructure? If yes, reuse beats build.
- Cross-region requirement — if data must live in multiple regions day-one, JuiceFS-on-S3 with regional caches is the simplest answer and probably wins.
