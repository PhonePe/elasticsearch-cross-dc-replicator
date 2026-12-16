# ES Replicator — End-to-End Replication Flow

This document explains **how translog-based replication works end to end**: the
coordination layer (Zookeeper leader election + START/STOP, Apache Helix shard
distribution), the source-side task machinery
(`com.phonepe.platform.es.connector.source.tasks`), checkpoints, retention leases, the
normal (push) replication path, the large-translog (pull) path, and how the sink
replays everything onto the target cluster.

For **what to put in the config file**, see
[`CONFIG_REFERENCE.md`](CONFIG_REFERENCE.md). For **how to embed the library in a host
app**, see [`INTEGRATION.md`](INTEGRATION.md). This document is about the **runtime
behaviour**.

---

## Table of contents

1. [Big picture](#1-big-picture)
2. [Modules involved](#2-modules-involved)
3. [Connector lifecycle (START / STOP)](#3-connector-lifecycle-start--stop)
4. [Coordination layer](#4-coordination-layer)
    - [4.1 Leader election](#41-leader-election)
    - [4.2 START / STOP command propagation](#42-start--stop-command-propagation-source-and-sink)
    - [4.3 Helix shard distribution](#43-helix-shard-distribution-source-only)
    - [4.4 Quorum safety](#44-quorum-safety-source-only)
5. [Source tasks package](#5-source-tasks-package)
6. [Checkpoints](#6-checkpoints)
7. [Retention leases & progress tracking](#7-retention-leases--progress-tracking)
8. [The normal (push) path](#8-the-normal-push-path)
9. [The large-translog (pull) path](#9-the-large-translog-pull-path)
10. [Sink side](#10-sink-side)
11. [Large-translog cleanup (TTL)](#11-large-translog-cleanup-ttl)
12. [Failure & recovery scenarios](#12-failure--recovery-scenarios)
13. [Zookeeper znode layout](#13-zookeeper-znode-layout)

---

## 1. Big picture

Replication moves data from a **source** Elasticsearch cluster to a **sink** cluster by
shipping **change operations** (create/update/delete) identified by their Elasticsearch
**sequence number** (`_seq_no`). Despite the "translog" naming used throughout the code
(`TranslogChanges`, `SerializedTranslog`), by default the operations are **not** read by
tailing translog files. The plugin reads the shard's operation history from **Lucene** via
`IndexShard.newChangesSnapshot("esr", fromSeqNo, toSeqNo, ...)` — i.e. the soft-deletes /
`_seq_no` history Lucene retains — bounded by sequence number. Starting the source connector
with `-DpreferTranslog=true` makes the plugin read from the shard's translog instead (see
`CONFIG_REFERENCE.md` §1). The translog terminology is kept because these are the same
logical operations ES writes to its transaction log.

![alt text](replication-flow.png)

Two independent processes:

- **Connector-SOURCE** (`EsReplicationSourceConnector`) — polls the source cluster, publishes
  translog changes + index metadata to Kafka.
- **Connector-SINK** (`EsReplicationSinkConnector`) — consumes from Kafka and replays onto the
  sink cluster.

Between them sit **Kafka** (two topics: translog changes + metadata) and **Zookeeper**.
Kafka is typically bridged across regions by **MirrorMaker**. The two connectors never
talk to each other directly — *except* for the large-translog pull path (§9), where the
sink fetches an oversized payload from the source cluster.

---

## 2. Modules involved

| Module | Role in the flow |
|--------|------------------|
| `es-replication-plugin` | Installed in **both** ES clusters. Exposes the REST/transport actions the connectors call: read shard translog, store/fetch large translog, create index, update mappings/settings, manage retention leases. |
| `es-connector-source` | The SOURCE connector: discovery, per-shard translog polling, checkpointing, lease renewal. |
| `es-connector-sink` | The SINK connector: Kafka consumers, translog replay, metadata apply. |
| `es-client` | `ESClient` / `ESRestClientImpl` — REST client the connectors use to talk to the plugin. |
| `replicator-queue` | Kafka-backed `MessageQueue` / consumer implementations. |
| `es-replicator-contrib` | Zookeeper leader election, Helix participant management, ZK checkpoint store. |
| `replicator-commons` | Shared abstractions: poll strategies, lifecycle, cluster-controller interfaces. |
| `replicator-models` | DTOs: `TranslogChanges`, `SerializedTranslog`, checkpoint models, lease requests, `StoredLargeTranslogDocument`, etc. |

---

## 3. Connector lifecycle (START / STOP)

**Entry point:** `EsReplicationSourceConnector` (source) / `EsReplicationSinkConnector`
(sink). Both expose `start()`, `stop()`, and `getReplicationManager()`.

On `start()` (source):

1. Guice (`ESSourceConnectorModule`) wires managers, tasks, factories, ZK, Helix.
2. The instance registers as a **Helix participant** (`HelixParticipantManager`).
3. The **cluster controller** (`ReplicationZkClusterControllerImpl`) begins polling ZK
   (every ~3s) for the current `ReplicationCommand` (START / STOP).
4. Background services start: `LargeTranslogCleanupJob` (source),
   `HousekeepingService` (sink).

Replication is not "on" until a **START** command is present (see §4.2). Control is also
available programmatically via the manager returned by `getReplicationManager()`:

```java
// SourceReplicationManager
ReplicationCommandExecutionStatus startReplication();
ReplicationCommandExecutionStatus stopReplication();
Optional<ZKCheckpoints> getAllZKCheckpoints();
List<...> resetIndexReplicationCheckpoints(List<...> resetRequests);
```

`stop()` triggers `GracefulShutdownManager`: it cancels running jobs, waits up to ~30s
for in-flight tasks to finish, **force-flushes checkpoints to ZK**, then tears down
schedulers.

---

## 4. Coordination layer

Both connectors use Zookeeper for coordination. The source uses it for Helix shard
distribution, checkpoints, and the START/STOP command. The sink uses it only for the
START/STOP command and for electing the instance that runs the replication lag monitor.

So §4.3 and §4.4 below are **source-side** mechanics. The sink participates in §4.1 (lag-monitor
leader election) and §4.2 (START/STOP).

### 4.1 Leader election

Two distinct "leader" mechanisms exist, and they are separate:

- **Helix controller leader (source).** Apache Helix elects its own controller; that leader owns
  the cluster-wide rebalancing duties — Helix resource rebalancing, offline-instance
  cleanup, and the ideal-state vs external-view **discrepancy check**. Shard ownership
  (§4.3) is driven entirely by Helix, not by an application-level election.
- **Zookeeper leader election (`ZkLeaderElector`, sink).** The sink instances compete for a
  Curator leader latch at `/leader/{clientId}` in ZK. The winner runs the
  `ReplicationLagMonitorTask` while replication is active; if it loses leadership or replication
  stops, the task is cancelled and another instance takes over.

### 4.2 START / STOP command propagation (source **and** sink)

Each side stores its current replication command in ZK, in a znode keyed by
cluster + role, e.g. `/es/replication/cluster/{clusterId}/controller/{source|sink}`,
holding a `ReplicationCommand` (`START` or `STOP`). Apart from the lag-monitor leader
election (§4.1), this is the only ZK interaction the sink relies on.

```
Operator/API writes ReplicationCommand(STOP) to the connector's command znode
        │
        ▼
ReplicationZkClusterControllerImpl.poll()  (every ~3s) detects the change
        │
        ▼
Fires registered Consumer<ReplicationCommand> listeners
        │
        ▼
SOURCE (SourceReplicationManager):
   START → schedule AutoFollowTask + MetadataReplicationTask
   STOP  → each running task receives STOP and cancel()s gracefully
SINK (SinkReplicationManagerImpl.handleReplicationMetadataStateChange):
   START → start translog + metadata stream processors (Kafka consumers)
   STOP  → stop the stream processors
```

So START/STOP is **soft** and cluster-wide *per side*: it flips replication on/off across
all instances of that connector within one poll cycle, without restarting the JVMs.
Source and sink are started/stopped independently.

### 4.3 Helix shard distribution (source only)

Apache Helix distributes **shards (partitions)** across the live connector instances so
each primary shard is replicated by exactly one instance.

- `HelixParticipantManager` registers each instance and, on the leader, creates/updates
  Helix **resources** (one resource per index, one partition per shard).
- The state model is **OnlineOffline** (`ShardReplicationStateModel` /
  `ShardReplicationStateModelFactory`), rebalanced in **FULL_AUTO** mode with **1
  replica** — i.e. exactly one owner per shard.
- **IdealState** = the desired assignment (partition → instance → `ONLINE`).
  **ExternalView** = what instances actually report. Helix drives transitions
  (`OFFLINE→ONLINE` / `ONLINE→OFFLINE`) to converge them.
- An instance learns which shards it owns via
  `HelixParticipantManager.getAssignedShardIds()` (reads the ExternalView). The
  `AutoFollowTask` uses this to only start `ShardReplicationTask`s for **locally owned**
  shards (`IndexResourceRegistry` tracks this locality).

When a shard moves A→B, Helix sends `ONLINE→OFFLINE` to A and `OFFLINE→ONLINE` to B. B
bumps the shard **epoch** on start; A then gets **fenced** (see §6, epoch fencing) and
stops cleanly. This guarantees no two instances double-write a shard's checkpoint.

The Curator namespace of the source's `CuratorFramework` plus the Helix cluster name isolate
deployments, so several replication clusters can share one ZK ensemble without interfering.

### 4.4 Quorum safety (source only)

`ReplicationZkClusterControllerImpl` / `HelixParticipantManager` enforce `minimumQuorum`
(default 3, **set to the number of ES nodes**). Before accepting shard assignments,
the instance counts Helix **live instances**; if `liveInstances < minimumQuorum` it
throws `QuorumNotMetException`, assigns no shards, and halts replication safely until
quorum is restored.

---

## 5. Source tasks package

`com.phonepe.platform.es.connector.source.tasks` contains six tasks. They form a
**spawn hierarchy** — discovery at the top, per-shard work at the bottom. Each task is a
polling job whose cadence is a `pollConfig` (FIXED_TIME_WAIT or ADAPTIVE, see
`CONFIG_REFERENCE.md` §5).

```
AutoFollowTask (singleton, always polling)
  └── IndexReplicationTask (one per matched index)
        └── ShardReplicationTask (one per owned primary shard)   ← core work
              ├── ShardRetentionLeaseRenewalTask (per shard)
              └── ShardRetentionLeaseMonitorTask (per shard)

MetadataReplicationTask (singleton, always polling)  ← independent
```

| Task | Scope | What it does |
|------|-------|--------------|
| **`AutoFollowTask`** | singleton | Discovers indices matching `indexPattern`, updates Helix resources, asks Helix which shards this instance owns, and spawns an `IndexReplicationTask` per index with owned shards. |
| **`IndexReplicationTask`** | per index | Watches shard routing for its index. For each **new STARTED primary** owned locally it spawns a `ShardReplicationTask`; when a shard is deleted or moves away it cancels the corresponding task. |
| **`ShardReplicationTask`** | per shard | **The core loop.** Reads the last checkpoint, fetches the next translog batch from the source plugin, publishes it to Kafka (fragmenting or switching to the large-translog path when needed), then advances the checkpoint. On init it bumps the epoch and starts the two lease tasks. |
| **`MetadataReplicationTask`** | singleton | Polls index metadata (mappings, settings, aliases), detects deltas against an in-memory cache (`IndexMetadataStore`), and publishes metadata messages to the metadata topic so the sink can create/alter indices. |
| **`ShardRetentionLeaseRenewalTask`** | per shard | Periodically renews an ES **retention lease** on the source shard up to the last *flushed* checkpoint seqNo, so ES keeps translog history the sink still needs. |
| **`ShardRetentionLeaseMonitorTask`** | per shard | Watches lease health; fires alert events when a lease is **missing** or **stale** (not advancing) beyond `alertThresholdInMinutes`. |

Supporting types: `models/ShardAssignment`, `ShardReplicateRequest`,
`IndexReplicateRequest` (what to replicate); `factories/*` (Guice assisted-inject
factories that build per-index / per-shard tasks); `controlplane/IndexResourceRegistry`
(tracks locally owned resources); `managers/TasksManager` (schedules/cancels jobs) and
`GracefulShutdownManager` (coordinated stop).

---

## 6. Checkpoints

A **checkpoint** records how far a shard has been replicated so the connector can resume
after a restart or reassignment without re-shipping everything.

**Model** (`store/ShardReplicationCheckpoint`, aggregated by
`IndexReplicationCheckpoint` → `ZKCheckpoints`):

```json
{
  "shardId": { "indexName": "alice.security.test", "id": 0 },
  "sequence": 12345,        // last replicated translog seqNo
  "timestamp": 1689234567890,
  "epoch": 3                // ownership generation (fencing)
}
```

- **Storage:** persisted in Zookeeper via `ZkShardReplicationCheckpointStore` at roughly
  `/{clusterId}/replication/checkpoint/{indexName}/{shardId}`. Writes use ZK
  **version-based optimistic locking** (`writeWithRetry`, retry on
  `BadVersionException`).
- **Manager:** `ShardsReplicationCheckpointManager` keeps in-memory registries
  (`ConcurrentHashMap`) for the current checkpoint, the last *flushed* checkpoint, and
  the epoch. Key methods: `loadCheckpoint`, `saveCheckpoint`, `getLastCheckpoint`,
  `getLastFlushedCheckpoint`, `incrementEpoch`, `getCurrentEpoch`, `forceFlushCheckpoint`,
  `cleanupShard`.
- **Resume:** on `ShardReplicationTask.init()` the manager loads the ZK checkpoint;
  polling then fetches from `sequence + 1`.

### Flush strategies

How often the in-memory checkpoint is persisted to ZK is pluggable
(`replicationCheckpointFlushStrategyConfig.type`):

| Strategy | Behaviour | Trade-off |
|----------|-----------|-----------|
| `PERIODIC` (`FlushPeriodicallyStrategy`) | Batches in memory, a background thread flushes every `intervalInSecs`. | Balanced — **recommended for production**. |
| `NOOP` (`NOOPCheckpointFlushStrategy`) | Never persists. | Dev/test only — no durability. |

Graceful shutdown always calls `forceFlushCheckpoint` so nothing is lost on a clean stop.

### Epoch fencing

`epoch` prevents a **stale** task (after a shard reassignment) from corrupting state:

```
Worker A owns shard-0 at epoch 1, publishes up to seqNo 100.
Shard-0 reassigned to Worker B → B.init() incrementEpoch() → epoch 2 (in ZK).
Worker A (still running) tries saveCheckpoint(101, epoch=1):
   ZkShardReplicationCheckpointStore sees existing epoch 2 > 1
   → throws EpochFencedException
Worker A catches it, logs, cancel()s the task. Worker B continues from 100.
```

The same check guards the lease renewal/monitor tasks, so a fenced worker relinquishes
the shard entirely.

---

## 7. Retention leases & progress tracking

ES trims translog history it thinks is no longer needed. If it trims ops the sink hasn't
consumed yet, replication breaks. **Retention leases** stop that.

- `ShardRetentionLeaseRenewalTask` reads the shard's **last flushed checkpoint** and
  calls the plugin to add/renew a retention lease pinned at that seqNo
  (`ShardRetentionLeaseManager.renewLease(seqNo)` — `synchronized`, caches the last
  renewed seqNo to skip redundant calls). ES will not trim translog below a live lease.
- `ShardRetentionLeaseMonitorTask` verifies the lease exists and keeps advancing; if it
  is missing or stale beyond `alertThresholdInMinutes` (default 6) it fires alert events
  (`fireMissingShardLeaseDetectedEvent` / `fireStaleShardLeaseDetectedEvent`).

---

## 8. The normal (push) path

Per poll of `ShardReplicationTask`:

1. Build a range request from the last checkpoint:
   `GET /_plugin/replication/shard/translog/changes` with `fromSeqNo`, `toSeqNo`,
   `maxBatchSizeInBytes` (32 MiB default), `maxDocumentSizeInBatch`,
   `preferTranslog` (via `ESRestClientImpl.getShardTranslogs`).
2. On the shard, the plugin's `TransportGetChangesAction` opens a **Lucene changes
   snapshot** — `indexShard.newChangesSnapshot("esr", fromSeqNo, toSeqNo, ...)`, or a
   translog history snapshot when `preferTranslog` is set — and
   collects operations by sequence number up to `maxBatchSizeInBytes` /
   `maxDocumentSizeInBatch`. It returns an `EsGetTranslogChangesResponse` — a list of
   `SerializedTranslog` ops (`translogBytes` Base64, `seqNo`, `primaryTerm`, `opType`).
3. `publish(...)` writes a `TranslogChanges` message to Kafka
   (`largeTranslogMetadata = null`, `translogs = [...]`). Optional
   `translogBatchFragmentationConfig` splits an over-large batch into smaller messages.
4. On success, `saveCheckpoint(toSeqNo)` (flushed per strategy). Metrics recorded.

On the sink, a `TranslogChangesStreamProcessor` picks the message up, and
`TranslogChangesHandler.process()` (seeing `largeTranslogMetadata == null`) calls
`followerEsClient.replayShardChanges(...)` →
`POST /_plugin/replication/translog/replay`, which applies the ops to the sink shard.

---

## 9. The large-translog (pull) path

Some batches are **too big for a Kafka message**. Instead of pushing them, the source
stashes the payload on its own cluster and publishes only a lightweight **reference**;
the sink then **pulls** the full payload from the source.

**Source side** (triggered when a Kafka write would exceed the limit, i.e. "limit
exceeded", and `pullBasedReplicationEnabled: true`):

1. `ShardReplicationTask.handleLargeTranslogRequest()` calls
   `esClient.storeLargeTranslog(StoreLargeTranslogRequest)` →
   `POST /_plugin/replication/translog/store`.
2. The source plugin (`RestStoreTranslogs`) fetches the changes and indexes them into the
   dedicated **`.replication.large.translogs`** index as a `StoredLargeTranslogDocument`:
    - `_id` = `{indexName}_{shardId}_{fromSeqNo}_{toSeqNo}` (e.g.
      `alice.security.test_0_29_79`)
    - `_source` = `{ indexName, shardId, translogResponse (full data), storedAt }`
3. The source publishes a small `TranslogChanges` to Kafka with `translogs: []` and
   `largeTranslogMetadata: { largeTranslogDocumentId, translogSizeInBytes }`.

**Sink side** (`TranslogChangesHandler.process()` sees `largeTranslogMetadata != null`):

4. It parses the seq range from the documentId (`TranslogSequenceRange.fromDocumentId`),
   builds a `FetchAndReplayRequest` (with a `callbackUrl` back to itself and an encrypted
   token via `TokenEncryptionManager`), and calls
   `followerEsClient.fetchAndReplayTranslogs(...)` →
   `POST /_plugin/replication/translog/fetch-and-replay` on the **source** plugin, passing
   `X-Replication-Sink-Token`.
5. The source plugin (`RestFetchAndReplayTranslogs`) fetches the stored document
   (`GET /.replication.large.translogs/_doc/{documentId}` →
   `EsGetTranslogChangesResponse`) and **replays** those ops onto the sink shard
   (`ReplayChangesAction`), returning a `ReplayTranslogChangesResponse`. The token is
   validated before the payload is served.

Net effect: the oversized translog travels **Source ES → Connector-Sink →
Sink ES** out-of-band, while Kafka only ever carries the tiny reference. The
`largeTranslogIndexName` **must be identical** on source and sink, and must stay in the
source's `indexPattern.excludePatterns` so it is never itself replicated as user data.

---

## 10. Sink side

The sink is deliberately simpler than the source: **no Helix, no ZK checkpoints, no
epoch fencing.** It uses ZK only for the **START/STOP** command (§4.2) and the
lag-monitor leader election (§4.1); all replication work across sink instances is
distributed by **Kafka consumer groups** (scale out by adding instances to the same
`group`). `EsReplicationSinkConnector` wires:

- **`ReplicationTask`** → `TranslogChangesStreamProcessorManager` starts
  `noOfTranslogStreamProcessors` parallel `TranslogChangesStreamProcessor`s. Each is a
  Kafka consumer (built by `TranslogChangesQueueConsumerFactory`) that deserializes
  `TranslogChanges` and hands them to `TranslogChangesHandler` (which chooses the normal
  vs large path from §8/§9). Offsets are committed **after** a successful replay
  (`enable.auto.commit: false`), giving at-least-once delivery.
- **`MetadataHandlerTask`** → `MetadataMessagesStreamProcessor` consumes the metadata
  topic; `IndexMetadataMessageHandler` **creates indices, applies mappings/settings, and
  adds/removes aliases** on the sink so translog replay has a target that matches the
  source. `indexCreationCommandConfig.retryConfig` (with jitter) governs create retries.
- **`HousekeepingService`** delegates replay requests; `SinkReplicationManagerImpl`
  exposes `startReplication` / `stopReplication` / `getLargeTranslogFromDocument`.
- **`ReplicationLagMonitorTask`** runs only on the elected leader while replication is
  active. Each poll it compares every monitored shard's local checkpoint on the source and
  the sink. When the sink is behind, it notes the source position and the time; if the sink
  has not reached that position within `maxReplicationDelayMillis`, the shard counts as
  lagging and a `REPLICATION_LAG_DETECTED` event is fired for the index. Failures to read
  checkpoints fire `REPLICATION_LAG_MONITOR_FAILED`. Configured by
  `replicationLagMonitorTaskConfig`.

Replay refresh behaviour is controlled by `replayConfig.refreshPolicy`
(`NONE` / `IMMEDIATE` / `WAIT_UNTIL`).

---

## 11. Large-translog cleanup (TTL)

`LargeTranslogCleanupJob` (source, enabled via `largeTranslogCleanupConfig.enabled`)
runs on a single-thread scheduler every `pollIntervalInSecs` (default 3600s). It deletes
documents from `.replication.large.translogs` whose `storedAt` is older than the cutoff:

```
cutoff = now - retentionMs
esClient.deleteDocumentsOlderThan(largeTranslogIndexName, "storedAt", cutoff)
```

`retentionMs` is taken from the **Kafka topic's `retention.ms`** (typically 7 days) via
`MessageQueue.getRetentionMs()` — so stale large-translog docs are purged in lockstep
with Kafka's own retention, and the pull index can't grow unbounded.

---

## 12. Failure & recovery scenarios

| Scenario | What happens |
|----------|--------------|
| **Source crash mid-checkpoint** | On restart, `loadCheckpoint()` returns the last *persisted* seqNo; polling resumes from `seqNo + 1`. Any re-shipped ops are handled idempotently on replay. With `PERIODIC` flush the replay window ≈ one flush interval. |
| **Shard reassignment** | Helix moves the shard; the new owner bumps the epoch; the old owner is **epoch-fenced** on its next checkpoint write and cancels. No double-write. |
| **Leader loss** | Helix elects a new controller and resumes rebalancing / discrepancy checks. Per-shard replication tasks are unaffected. |
| **Quorum loss** | `QuorumNotMetException` → Replication tasks will not start until `>= minimumQuorum` live instances return. |
| **Batch too big for Kafka** | Automatically handled by the large-translog pull path (§9) when `pullBasedReplicationEnabled: true`; otherwise fragmentation splits the batch. |

---

## 13. Zookeeper znode layout

Paths are relative to each connector's `CuratorFramework` namespace (and the Helix cluster
name for Helix data); exact strings may vary by version.

**Source connector:**

```
/es/replication/cluster/{clusterId}/controller/source   ← ReplicationCommand (START/STOP)
/{clusterId}/replication/checkpoint/{indexName}/{shardId}  ← ShardReplicationCheckpoint JSON
/{namespace}/HELIX/
    INSTANCES/ ...            ← participant configs
    LIVEINSTANCES/ ...        ← ephemeral liveness (quorum counting)
    IDEALSTATES/{resource}    ← desired shard→instance assignment
    EXTERNALVIEW/{resource}   ← actual reported state
    CONTROLLER_STATE/ ...     ← Helix controller/leader
```

**Sink connector** (the command znode and the lag-monitor election; no Helix resources, no checkpoints):

```
/leader/{clientId}                                     ← lag-monitor leader-election ephemerals
/es/replication/cluster/{clusterId}/controller/sink     ← ReplicationCommand (START/STOP)
```


---

## See also

- [`CONFIG_REFERENCE.md`](CONFIG_REFERENCE.md) — every configuration field, incl.
  `pullBasedReplicationEnabled`, `preferTranslog`, poll strategies, flush
  strategy, quorum, and cleanup.
- [`INTEGRATION.md`](INTEGRATION.md) — embedding the connectors in a host application,
  control APIs, and the `ESClient` REST client.