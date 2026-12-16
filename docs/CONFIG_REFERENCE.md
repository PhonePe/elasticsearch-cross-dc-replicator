# ES Replicator — Configuration Reference

This document describes the **configuration classes that ship with this library**, field by
field, and how each one affects replication.

Every class can be built in Java with its Lombok builder, or deserialized by Jackson from YAML or
JSON. The YAML snippets below show the JSON property names; polymorphic blocks (`pollConfig`,
`replicationCheckpointFlushStrategyConfig`) choose their implementation with a `type` property.

> **Complete example:** [`sample-config.yml`](sample-config.yml) has one block for each class in
> this document (both Elasticsearch clients, the source and sink connector configs, and the four
> Kafka producer/consumer configs) with typical values. Every block deserializes into its class
> and passes the classes' validation constraints. Use it as a starting point and replace the
> placeholders for your environment.

How your host application is wired — HTTP server, logging, service discovery, how Zookeeper and
Kafka connections are created, metrics reporting — lives outside this library and is not covered
here. See [`INTEGRATION.md`](INTEGRATION.md) for what the host application must provide.

---

## Table of contents

1. [Backward-compatibility: `legacyTranslogSupportEnabled`](#1-backward-compatibility-legacytranslogsupportenabled)
2. [Elasticsearch client (`EsClientConfiguration`)](#2-elasticsearch-client-esclientconfiguration)
3. [Sink connector (`SinkConnectorConfig`)](#3-sink-connector-sinkconnectorconfig)
4. [Source connector (`SourceConnectorConfig`)](#4-source-connector-sourceconnectorconfig)
5. [Poll strategies (shared)](#5-poll-strategies-shared)
6. [Kafka producers / consumers](#6-kafka-producers--consumers)

---

## 1. Backward-compatibility: `legacyTranslogSupportEnabled`

```yaml
# SourceConnectorConfig
tasksConfig:
  shardReplicationTaskConfig:
    legacyTranslogSupportEnabled: false
```

**Type:** boolean · **Default:** `false` · **Applies to:** the **source** connector's
shard-replication task.

**What it does.** When a translog operation is read from the source cluster it is
serialized to a byte stream before being published. With
`legacyTranslogSupportEnabled: true`, the source plugin pins that serialization to
Elasticsearch's **minimum-compatible transport version** instead of the running
node's native version. Concretely (see
`RestUtil.serializeTranslog`):

```java
if (legacyTranslogSupportEnabled) {
    streamOutput.setTransportVersion(TransportVersions.MINIMUM_COMPATIBLE);
}
```

**Why it exists — backward compatibility only.** The translog wire format can change
between Elasticsearch versions. When the source and sink are **not** on the same
build — for example during a rolling upgrade, or when replaying translogs produced by
an older cluster — the native format may not deserialize cleanly on the other side.
Pinning to the minimum-compatible transport version produces bytes that older nodes
can still read.

> ⚠️ This flag is a **compatibility shim, not a feature.** Keep it `false` on
> homogeneous, same-version source↔sink deployments. Only turn it on when you have a
> concrete version-skew reason to, and turn it back off once both sides are on the
> same version. It is **only applicable to Elasticsearch 8.x**.

---

## 2. Elasticsearch client (`EsClientConfiguration`)

`com.phonepe.plaftorm.es.replicator.commons.EsClientConfiguration` describes one Elasticsearch
cluster. It is passed to `ESConnection` to build the `ESClient` the connectors use.

```yaml
embedded: false          # false => connect to a real cluster (true is test-only)
port: 9200               # ES HTTP port
hosts:
  - <host-1>             # supply the COMPLETE host list here
cluster: <cluster>       # cluster name
userName: <username>
password: <password>
secure: <true/false>     # true => HTTPS
```

- `embedded` — `true` spins up an in-process node (tests only); production is always
  `false`.
- `hosts` — list **all** cluster nodes here, not just one, so the client can
  spread/failover requests.
- `secure` — `true` for HTTPS, `false` for plain HTTP.

The **source** connector needs one client, pointed at the source cluster. The **sink** connector
needs two: one for the sink cluster and one pointed back at the **source** cluster, which it uses
to *pull* oversized (large-translog) payloads during pull-based replication. Supply the complete
host list for both.

---

## 3. Sink connector (`SinkConnectorConfig`)

```yaml
largeTranslogIndexName: .replication.large.translogs
noOfTranslogStreamProcessors: 2
translogChangesStreamProcessorConfig:
  retryConfig:
    delayInSecs: 5
    maxRetries: 1000000000
  replayConfig:
    refreshPolicy: NONE
indexCreationCommandConfig:
  retryConfig:
    delayInSecs: 20
    maxRetries: 10
    jitterInSecs: 10
replicationLagMonitorTaskConfig:
  pattern:
    - <index-regex>
  excludePatterns:
    - \.replication\.large\.translogs
  maxReplicationDelayMillis: 120000
  pollConfig:
    type: FIXED_TIME_WAIT
    minSleepTimeInMs: 30000
```

- `largeTranslogIndexName` — name of the dedicated index that holds oversized
  translog payloads for pull-based replication. **Must match** the source side.
  Default `.replication.large.translogs`.
- `noOfTranslogStreamProcessors` — replay parallelism. Drives how many consumer
  streams replay translog changes onto the sink cluster (default `1`).
- `translogChangesStreamProcessorConfig` **(required)**:
    - `retryConfig` **(required)** — retry policy while replaying translog changes:
      `delayInSecs` (wait between retries) and `maxRetries` (max attempts; a huge value ≈
      retry forever).
    - `replayConfig.refreshPolicy` — Elasticsearch refresh policy used when replaying:
      `NONE` (default), `IMMEDIATE`, or `WAIT_UNTIL`.
- `indexCreationCommandConfig.retryConfig` **(required)** — retry policy for creating an index
  on the sink before its data can be replayed:
    - `delayInSecs`, `maxRetries` — base delay and attempt cap.
    - `jitterInSecs` — random jitter added to each delay to avoid thundering-herd
      index-creation storms.

### `replicationLagMonitorTaskConfig` (required)

Configures the **replication lag monitor**. One sink instance, chosen by leader election, runs it
while replication is active. On every poll it reads each shard's local checkpoint from both
clusters through the plugin. When the sink is behind, it remembers the source position at that
moment and measures how long the sink takes to reach it. A shard whose sink has not caught up
within `maxReplicationDelayMillis` counts as lagging, and a `REPLICATION_LAG_DETECTED` event is
fired for the index. Because the check is time-based, a large but fast-moving backlog does not
trigger it.

- `pattern` — Java regular expressions; only indices whose names match are monitored. Must
  contain at least one entry.
- `excludePatterns` — Java regular expressions for indices to skip. Must contain at least one
  entry; use a pattern that matches nothing (for example `$^`) if you don't need exclusions.
- `maxReplicationDelayMillis` — how long a shard may take to catch up before it counts as
  lagging. Minimum `1000` (1 second).
- `pollConfig` **(required)** — how often the check runs (see [§5](#5-poll-strategies-shared)).

---

## 4. Source connector (`SourceConnectorConfig`)

```yaml
largeTranslogCleanupConfig:
  enabled: false
  pollIntervalInSecs: 3600
minimumQuorum: 3
replicationCheckpointFlushStrategyConfig:
  type: PERIODIC
  intervalInSecs: 10
tasksConfig:
  indexPattern:
    pattern:
      - <index-regex>
    excludePatterns:
      - \.replication\.large\.translogs
  autoFollowTaskConfig: ...
  metadataReplicationTaskConfig: ...
  shardReplicationTaskConfig: ...
  shardRetentionLeaseRenewalTaskConfig: ...
  shardRetentionLeaseMonitorTaskConfig: ...
```

### Top-level fields

- `largeTranslogCleanupConfig` — background cleanup of the large-translog index so
  pull-based payloads don't accumulate:
    - `enabled` — turn cleanup on/off (default `false`).
    - `pollIntervalInSecs` — how often the cleanup sweep runs (default `3600`, min `1`).
- `minimumQuorum` — minimum number of live connector instances (Helix participants) required
  before shards are assigned. **Set this equal to the number of ES nodes in the cluster**
  (default `3`).
- `replicationCheckpointFlushStrategyConfig` **(required)** — how often replication checkpoints
  are persisted to Zookeeper:
    - `type: PERIODIC` — flush on a timer every `intervalInSecs`. Recommended for production.
    - `type: NOOP` — never persist (testing only).
- `offlineInstancePurgeAfterMs` — Helix instances that have been offline longer than this are
  purged (default 24 hours).
- `purgeIntervalSeconds` — how often that purge runs (default `3600`).
- `discrepancyCheckIntervalSeconds` — how often the Helix IdealState vs ExternalView check runs
  (default `120`).

### `tasksConfig` (required)

Groups the poll-driven tasks the source runs.

- `indexPattern.pattern` — Java regular expressions for the indices to replicate. Must contain
  at least one entry.
- `indexPattern.excludePatterns` — Java regular expressions for indices to skip. Must contain at
  least one entry. **Always keep** `\.replication\.large\.translogs` here — the large-translog
  index must never be replicated as if it were user data.

#### `autoFollowTaskConfig`

Discovers new indices/shards matching the pattern and starts following them.

```yaml
autoFollowTaskConfig:
  pollConfig:
    type: FIXED_TIME_WAIT
    jitterInMs: 5000
    minSleepTimeInMs: 7000
```

#### `metadataReplicationTaskConfig`

Replicates index metadata (mappings, settings, aliases). Uses an `ADAPTIVE` poll (see §5).

- `fullMetadataPushIntervalInSeconds` — besides publishing changes as they are detected, the
  task periodically re-publishes the full metadata of all matching indices at this interval
  (default `60`).
- `jitterMaxIntervalInSeconds` — up to this many seconds of random jitter added to that
  interval (default `60`).

#### `shardReplicationTaskConfig`

The core task that pulls translog changes per shard and publishes them.

```yaml
shardReplicationTaskConfig:
  pullBasedReplicationEnabled: false
  legacyTranslogSupportEnabled: false   # 8.x only — see §1
  perPollRecordsFetchSize: 50
  maxBatchSizeInBytes: 33554432         # 32 MiB
  largeTranslogIndexName: .replication.large.translogs
  translogBatchFragmentationConfig:
    enabled: true
    maxFragmentSizeInBytes: 4718592     # ** MANDATORY when enabled (a.k.a. maxDocumentSizeInBatch)
  pollConfig:
    type: ADAPTIVE
    ...
```

- `pullBasedReplicationEnabled` — when a translog batch is too big for a Kafka message,
  `true` stores it in `largeTranslogIndexName` on the source and publishes only a
  lightweight reference; the sink then **pulls** the full payload over HTTP. `false` =
  push everything through Kafka (default). Like every field in this block, it applies to all
  replicated indices and shards.
- `legacyTranslogSupportEnabled` — backward-compatibility serialization shim, **8.x
  only**. See [§1](#1-backward-compatibility-legacytranslogsupportenabled). Keep
  `false` unless you have version skew.
- `perPollRecordsFetchSize` — max translog operations fetched per poll.
- `maxBatchSizeInBytes` — cumulative byte ceiling for a fetched batch; the plugin
  closes a batch once this is exceeded (default `32 MiB`).
- `largeTranslogIndexName` — must match the sink's value (default
  `.replication.large.translogs`).
- `translogBatchFragmentationConfig` — splits large batches into smaller fragments
  (default: disabled, 1 MiB):
    - `enabled` — turn fragmentation on/off.
    - `maxFragmentSizeInBytes` — **mandatory when enabled.** Per-document/fragment size
      cap; on the plugin side this is the `maxDocumentSizeInBatch` parameter. Any single
      document larger than this triggers the large-translog (pull) path.

#### `shardRetentionLeaseRenewalTaskConfig`

Periodically renews retention leases on source shards so ES keeps the translog history
the connector still needs. `FIXED_TIME_WAIT`, e.g. `minSleepTimeInMs: 300000` (5 min).

#### `shardRetentionLeaseMonitorTaskConfig`

Watches retention-lease age and alerts if leases fall behind.

- `pollConfig` — `FIXED_TIME_WAIT`, e.g. a 5-min sleep.
- `alertThresholdInMinutes` — raise an alert if a lease is older than this
  (e.g. `6`).

---

## 5. Poll strategies (shared)

Every task above takes a `pollConfig`. Two strategies exist:

**`FIXED_TIME_WAIT`** — sleep a fixed amount between polls.

```yaml
pollConfig:
  type: FIXED_TIME_WAIT
  minSleepTimeInMs: 7000    # base sleep
  jitterInMs: 5000          # random extra (0..jitter) added each cycle
```

**`ADAPTIVE`** — back off when idle, speed up when there's work.

```yaml
pollConfig:
  type: ADAPTIVE
  minSleepTimeInMs: 100     # fastest poll interval (work available)
  maxSleepTimeInMs: 5000    # slowest poll interval (idle)
  delayMultiplier: 0.20     # how aggressively the interval grows toward max
  retryWaitConfig:          # exponential backoff on errors
    baseBackoffTimeInMillis: 200
    backoffMultiplier: 2.0
    maxBackoffTimeInMillis: 600000
```

- `minSleepTimeInMs` / `maxSleepTimeInMs` — lower/upper bounds on the poll interval.
- `delayMultiplier` — growth factor moving the interval from min toward max while idle.
- `retryWaitConfig` — exponential backoff applied when a poll errors:
  `base * multiplier^n`, capped at `maxBackoffTimeInMillis` (defaults: 200 ms, ×2.0, 10 min).

---

## 6. Kafka producers / consumers

`replicator-queue` provides `KafkaProducerConfig` (source side, used by `KafkaMessageQueue`) and
`KafkaConsumerConfig` (sink side, used by `KafkaMessageQueueConsumer`). Producers and consumers
must reference the **same topics**. You need two of each — one pair for **translog changes** and
one for **metadata messages**.

```yaml
# KafkaProducerConfig (source)
bootstrapServers: <broker-1:9092,broker-2:9092>
topicName: <topic>
properties:
  acks: all               # wait for all in-sync replicas
  max.request.size: 5242880

# KafkaConsumerConfig (sink)
bootstrapServers: <broker-1:9092,broker-2:9092>
topic: <topic>
group: <consumer-group>
commitIntervalInSeconds: 30
consumerProperties:
  auto.offset.reset: earliest   # start from oldest on a new group
  enable.auto.commit: false     # the connector commits offsets itself
  max.poll.records: 20
  max.poll.interval.ms: 300000
```

- `properties` / `consumerProperties` — passed straight to the Kafka client.
- `acks: all` — durability: the leader waits for all in-sync replicas.
- `max.request.size` — largest producible message; batches above this must go through
  pull-based replication instead.
- `auto.offset.reset: earliest` — a fresh consumer group replays from the start.
- `enable.auto.commit: false` — Kafka's auto-commit stays off; the consumer commits offsets
  **only** for messages it has finished handling, every `commitIntervalInSeconds`
  (default `30`), so nothing is skipped on restart.
- `max.poll.records` / `max.poll.interval.ms` — batch size per poll and the max gap
  between polls before Kafka considers the consumer dead.
