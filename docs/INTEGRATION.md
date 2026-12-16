# Integrating `elasticsearch-cross-dc-replicator`

This guide explains how to embed the **elasticsearch-cross-dc-replicator** library into your own
application to replicate data from a *source* Elasticsearch cluster to a *sink* Elasticsearch
cluster.

It is written for engineers building a host service (for example a Dropwizard, Spring Boot,
or plain-Guice application). The examples use this library's classes, plus the third-party
libraries it builds on (Curator, Vert.x, Jackson), and show which classes you construct, how you
wire their dependencies, how you drive their lifecycle, and which configuration you must supply.
Adapt the wiring to your own application and framework.

> **Looking for the runtime flow?** For how replication actually works end to end —
> Zookeeper START/STOP, checkpoints, Helix shard distribution, the source
> `...connector.source.tasks` package, and the push vs pull (large-translog) paths — see
> [`REPLICATION_FLOW.md`](REPLICATION_FLOW.md). For the config fields, see
> [`CONFIG_REFERENCE.md`](CONFIG_REFERENCE.md).

---

## Table of contents

1. [How it works](#1-how-it-works)
2. [Architecture at a glance](#2-architecture-at-a-glance)
3. [Prerequisites & infrastructure](#3-prerequisites--infrastructure)
4. [Installing the Elasticsearch plugin](#4-installing-the-elasticsearch-plugin)
5. [Maven coordinates](#5-maven-coordinates)
6. [Core building blocks](#6-core-building-blocks)
7. [Integrating the SOURCE connector](#7-integrating-the-source-connector)
    - [7.4 Pull-based replication (large translogs)](#74-pull-based-replication-large-translogs)
8. [Integrating the SINK connector](#8-integrating-the-sink-connector)
9. [Configuration reference](#9-configuration-reference)
10. [Driving replication (control APIs)](#10-driving-replication-control-apis)
11. [The `ESClient` REST client](#11-the-esclient-rest-client)
12. [Local end-to-end setup](#12-local-end-to-end-setup)
13. [Integration checklist](#13-integration-checklist)

---

## 1. How it works

`elasticsearch-cross-dc-replicator` performs **translog-based replication**. It has three cooperating
pieces:

| Piece | Where it runs | Responsibility |
|-------|---------------|----------------|
| **ES replication plugin** (`es-replication-plugin`) | Installed inside *both* Elasticsearch clusters | Exposes REST/transport actions to read shard translog changes, fetch index metadata, create indices, update mappings/settings, and manage retention leases. |
| **Source connector** (`es-connector-source`) | Your host application (source side) | Polls the source cluster for shard translog changes + metadata changes and publishes them to a message queue (Kafka). |
| **Sink connector** (`es-connector-sink`) | Your host application (sink side) | Consumes from the queue and replays translog changes + metadata onto the sink cluster. |

Between the two connectors sits a **Kafka** queue (two topics: one for translog changes, one for
metadata messages) and **Zookeeper** (checkpoint storage + leader election / cluster
coordination).

```
 ┌──────────────┐  translog changes  ┌───────────┐               ┌────────────┐ replay changes ┌────────────┐
 │  Source ES   │  ── plugin REST ──▶│  Source   │ ── Kafka ──▶  │    Sink    │  ───────────▶  │  Sink ES   │
 │  (+ plugin)  │                    │ connector │   topics      │  connector │                │ (+ plugin) │
 └──────────────┘                    └───────────┘               └────────────┘                └────────────┘
        ▲                                  │                            │                            ▲
        │                                  ▼                            ▼                            │
     retention                        Zookeeper                    Zookeeper                   create index /
      leases                       (checkpoints,               (coordination)                  update mapping
                                   leader election)
```

The source connector never talks to the sink connector directly — everything flows through Kafka,
so the two sides can be deployed, scaled, and restarted independently.

### Push vs. pull replication

By default the source connector **pushes** every translog batch through Kafka. Some batches,
however, are too large to fit in a Kafka message. For those the library supports a **pull-based**
mode (enabled with `pullBasedReplicationEnabled`, a single source-connector setting that applies
to all replicated indices): the source stores the oversized
translog in a dedicated index on the source cluster and publishes only a lightweight *reference*
through Kafka. The sink then **pulls** the full payload directly from the source cluster. See
[§7.4 Pull-based replication](#74-pull-based-replication-large-translogs) for details.

---

## 2. Architecture at a glance

The library is a multi-module Maven project (`groupId: com.phonepe.platform`). The modules you
integrate against:

| Module | Purpose |
|--------|---------|
| `es-replication-plugin` | Elasticsearch plugin — install into the ES clusters (not a host-app dependency). |
| `es-connector-source` | Source connector: `EsReplicationSourceConnector` + `SourceReplicationManager`. |
| `es-connector-sink` | Sink connector: `EsReplicationSinkConnector` + `ReplicationManager`. |
| `es-client` | REST client (`ESClient`) used to talk to the replication plugin. |
| `replicator-queue` | Kafka-backed `MessageQueue` / `MessageQueueConsumer` implementations. |
| `replicator-commons` | Shared abstractions: queue interfaces, cluster coordination, lifecycle, config types. |
| `replicator-models` | DTOs — `TranslogChanges`, `Metadata`, checkpoints, lease requests, etc. |
| `es-replicator-contrib` | Zookeeper-based implementations of leader election, cluster controller, checkpoint store. |

You do **not** depend on `es-connector-sink` in a source-only deployment, and vice-versa.

---

## 3. Prerequisites & infrastructure

To run replication you need:

1. **Two Elasticsearch clusters** (source + sink) on a matching major version (this library
   targets **Elasticsearch 8.15.3**), each with the replication plugin installed.
2. **A Kafka cluster** — two topics: one for translog changes, one for metadata messages.
3. **A Zookeeper ensemble** — used for checkpoint storage and connector leader election /
   cluster coordination.
4. **A JVM host application** (Java 17) that embeds the source connector, the sink connector, or
   both (typically deployed as two separate processes).

---

## 4. Installing the Elasticsearch plugin

The connectors talk to the clusters through the replication plugin's REST API, so the plugin
**must** be installed on every node of both clusters.

Build the plugin:

```bash
mvn clean package -DskipTests
# Plugin zip is produced under es-replication-plugin/target/releases/
```

Install into a cluster node (standard Elasticsearch plugin flow):

```bash
bin/elasticsearch-plugin install file:///path/to/es-replication-plugin-<version>.zip
# then restart the node
```

Verify installation:

```bash
curl -u elastic:<password> http://<es-host>:9200/_cat/plugins?v
```

The plugin registers the following REST endpoints (used internally by `ESClient` — you rarely
call them by hand):

| Method | Path | Purpose |
|--------|------|---------|
| GET  | `/_plugin/replication/index/metadata` | Fetch index metadata (mappings, settings, shards). |
| GET  | `/_plugin/replication/index/checkpoints` | Fetch replication checkpoints. |
| GET  | `/_plugin/replication/shard/translog/changes` | Read translog changes for a shard. |
| POST | `/_plugin/replication/translog/replay` | Replay translog changes on the sink. |
| POST | `/_plugin/replication/translog/fetch-and-replay` | Fetch + replay in one call. |
| POST | `/_plugin/replication/translog/store` | Store large translogs. |
| POST | `/_plugin/replication/create/index` | Create an index on the sink. |
| POST | `/_plugin/replication/metadata/update` | Update index mappings. |
| POST | `/_plugin/replication/settings/update` | Update index settings. |
| POST | `/_plugin/replication/lease` | Add / renew a shard retention lease. |
| POST | `/_plugin/replication/lease/retain` | Retain latest checkpoint sequences. |
| GET  | `/_index/plugin/stats` | Plugin statistics. |

> A ready-made local Docker setup that builds the plugin and starts two clusters with it
> pre-installed lives under [`dev-setup/`](../dev-setup/DEV_SETUP.md).

---

## 5. Maven coordinates

All artifacts share the library version. Define it once as a property:

```xml
<properties>
    <!-- use the latest release of the 8.15.3.x line -->
    <elasticsearch.replicator.version>LATEST_RELEASE</elasticsearch.replicator.version>
</properties>
```

**Source-side host module:**

```xml
<dependency>
    <groupId>com.phonepe.platform</groupId>
    <artifactId>es-connector-source</artifactId>
    <version>${elasticsearch.replicator.version}</version>
</dependency>
<dependency>
    <groupId>com.phonepe.platform</groupId>
    <artifactId>es-replicator-contrib</artifactId>
    <version>${elasticsearch.replicator.version}</version>
</dependency>
<dependency>
    <groupId>com.phonepe.platform</groupId>
    <artifactId>replicator-queue</artifactId>
    <version>${elasticsearch.replicator.version}</version>
</dependency>
```

**Sink-side host module:**

```xml
<dependency>
    <groupId>com.phonepe.platform</groupId>
    <artifactId>es-connector-sink</artifactId>
    <version>${elasticsearch.replicator.version}</version>
</dependency>
<dependency>
    <groupId>com.phonepe.platform</groupId>
    <artifactId>es-replicator-contrib</artifactId>
    <version>${elasticsearch.replicator.version}</version>
</dependency>
<dependency>
    <groupId>com.phonepe.platform</groupId>
    <artifactId>replicator-queue</artifactId>
    <version>${elasticsearch.replicator.version}</version>
</dependency>
```

`es-connector-source` / `es-connector-sink` transitively pull in `es-client`,
`replicator-commons`, and `replicator-models`, so you do not need to declare those directly.

You will also need standard infrastructure libraries in your host app: an ES REST client stack,
`vertx-core` + `vertx-kafka-client` (for the Kafka queue), and `curator-recipes` (for Zookeeper).

---

## 6. Core building blocks

Both connectors are constructed via a **Lombok builder** and expose a simple lifecycle plus a
manager for control operations.

| Connector | Entry-point class | Manager (control API) |
|-----------|-------------------|-----------------------|
| Source | `com.phonepe.platform.es.connector.source.EsReplicationSourceConnector` | `SourceReplicationManager` |
| Sink   | `com.phonepe.platform.es.connector.sink.EsReplicationSinkConnector` | `ReplicationManager` |

Common lifecycle contract for both:

```java
connector.start();                 // start all internal tasks / consumers
connector.stop();                  // graceful shutdown
connector.getReplicationManager(); // control-plane API (start/stop/status/checkpoints...)
```

The dependencies you must **provide** to those builders come from `replicator-commons`,
`replicator-queue`, `es-client`, and `es-replicator-contrib`:

| Dependency | Type | Typical implementation |
|------------|------|------------------------|
| ES client | `com.phonepe.platform.es.client.ESClient` | `ESRestClientImpl` |
| Cluster coordination | `ReplicationClusterController` | `es-replicator-contrib` ZK impl |
| Shard assignment / control plane | `IndexResourceRegistry` | Apache Helix-based registry (current mechanism) |
| Leader election | `LeaderElector` | `ZkLeaderElector` (`es-replicator-contrib`). Required by the sink, which elects one instance to run the replication lag monitor. The source builder still requires one (`metadataPollerTaskElector`) but no longer uses it. |
| Checkpoint store (source) | `ShardReplicationCheckpointStore` | `es-replicator-contrib` ZK impl |
| Message queue (source out) | `MessageQueue<TranslogChanges>` / `MessageQueue<Metadata>` | `KafkaMessageQueue` |
| Message consumer (sink in) | `MessageQueueConsumer<Metadata>` + a `TranslogChangesQueueConsumerFactory` | `KafkaMessageQueueConsumer` |
| Cluster identity | `ReplicatorClusterInfo` | build it yourself (see below) |
| Events publisher | `SourceEventsPublisher` / `SinkEventsPublisher` | provided by the library |

`ReplicatorClusterInfo` identifies this connector instance:

```java
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo.Role;

ReplicatorClusterInfo clusterInfo = ReplicatorClusterInfo.builder()
        .clusterId("perf-local-002")
        .name("my-es-replicator")
        .role(Role.SOURCE_CONNECTOR)   // or Role.SINK_CONNECTOR
        .instanceId(System.getenv("INSTANCE_ID"))
        .build();
```

---

## 7. Integrating the SOURCE connector

### 7.1 Build the connector

```java
import com.phonepe.platform.es.connector.source.EsReplicationSourceConnector;

EsReplicationSourceConnector sourceConnector = EsReplicationSourceConnector.builder()
        .shardReplicationCheckpointStore(checkpointStore)   // ShardReplicationCheckpointStore (ZK impl)
        .changeEventsMessageQueue(translogQueue)            // MessageQueue<TranslogChanges> (Kafka producer)
        .metadataMessageQueue(metadataQueue)                // MessageQueue<Metadata> (Kafka producer)
        .esClient(esClient)                                 // ESClient pointing at the SOURCE cluster
        .replicationClusterController(clusterController)    // ReplicationClusterController (ZK impl)
        .sourceConnectorConfig(sourceConnectorConfig)       // SourceConnectorConfig (below)
        .metricRegistry(metricRegistry)
        .metadataPollerTaskElector(leaderElector)           // LeaderElector — DEPRECATED, metadata-poller task only
        .replicatorClusterInfo(clusterInfo)                 // ReplicatorClusterInfo (role = SOURCE_CONNECTOR)
        .objectMapper(objectMapper)
        .sourceEventsPublisher(sourceEventsPublisher)       // SourceEventsPublisher
        .indexResourceRegistry(indexResourceRegistry)       // IndexResourceRegistry (Helix control plane — shard assignment)
        .workerId(workerId)                                 // stable per-instance worker id
        .build();

sourceConnector.start();
```

### 7.2 Wire the dependencies (Guice example)

In practice you provide the builder's dependencies through DI. The key providers:

```java
public class SourceConnectorModule extends AbstractModule {

    private final MetricRegistry metricRegistry;
    private final ReplicatorClusterInfo clusterInfo;          // role = SOURCE_CONNECTOR
    private final EsClientConfiguration sourceEsConfig;       // SOURCE cluster
    private final KafkaProducerConfig translogProducerConfig; // translog-changes topic

    // Zookeeper client (checkpoints + coordination). The es-replicator-contrib classes
    // look it up under the name "kfkCurator".
    @Provides @Singleton @Named("kfkCurator")
    CuratorFramework provideCurator() {
        return CuratorFrameworkFactory.builder()
                .namespace("<zk-namespace>")
                .connectString("<zk-host-1:2181>,<zk-host-2:2181>")
                .retryPolicy(new RetryForever(3000))
                .build();
    }

    // ES REST client pointed at the SOURCE cluster
    @Provides @Singleton
    ESClient esClient() {
        ESConnection connection = new ESConnection(sourceEsConfig);
        return new ESRestClientImpl(connection.createRestClientBuilder(), metricRegistry, clusterInfo);
    }

    // Kafka producer queue for translog changes (MessageSerializer is a functional interface)
    @Provides @Singleton
    MessageQueue<TranslogChanges> translogQueue(Vertx vertx, ObjectMapper mapper) {
        MessageSerializer<TranslogChanges> serializer = value -> {
            try {
                return mapper.writeValueAsBytes(value);
            } catch (JsonProcessingException e) {
                throw new IllegalStateException(e);
            }
        };
        return new KafkaMessageQueue<>(vertx, translogProducerConfig, serializer, /*partitionKeyMapper*/ null);
    }

    // The metadata queue is built the same way from its own KafkaProducerConfig.
    // Checkpoint store, cluster controller and leader elector come from es-replicator-contrib
    // (ZkShardReplicationCheckpointStore, ReplicationZkClusterControllerImpl, ZkLeaderElector),
    // constructed from the same CuratorFramework. The IndexResourceRegistry is
    // HelixParticipantManager from the same module.
}
```

> Note the `CuratorFramework` must be **started** before the connector starts. A common pattern is
> a dedicated `Managed`/lifecycle component (ordered to run first) that calls
> `curatorFramework.start()` and `blockUntilConnected()`.

### 7.3 Manage the lifecycle

Wrap the connector in your framework's managed-lifecycle abstraction so it starts and stops with
the app. With Dropwizard:

```java
@Singleton
public class SourceConnectorManager implements Managed {
    private final EsReplicationSourceConnector connector;

    @Override public void start() throws Exception { connector.start(); }
    @Override public void stop()  throws Exception { connector.stop();  }

    public SourceReplicationManager getReplicationManager() {
        return connector.getReplicationManager();
    }
}
```

### 7.4 Pull-based replication (large translogs)

Kafka messages have a size limit (`max.request.size`). When a shard produces a translog batch
larger than what can be published, the source throws `TranslogPayloadTooLargeException`. There are
two ways the connector reacts, controlled by `pullBasedReplicationEnabled` in
`shardReplicationTaskConfig`. It is set once for the source connector and applies to every
replicated index and shard:

- **`false` (default, push-only):** the batch fails and is retried. If batches are persistently
  too large, replication for that shard stalls until the payload shrinks or limits are raised.
- **`true` (pull-based):** instead of failing, the source **stores the oversized translog in a
  dedicated index** on the source cluster (`largeTranslogIndexName`, default
  `.replication.large.translogs`) via the plugin's `/_plugin/replication/translog/store` action,
  and publishes only a small *reference* event through Kafka. The sink consumes that reference and
  **pulls the full translog directly from the source cluster** using its `sourceEsClient`, then
  replays it onto the sink. A `LargeTranslogDetected` event is also fired via
  `SourceEventsPublisher` for observability.

Enable it in the source config:

```yaml
sourceConnectorConfig:
  tasksConfig:
    shardReplicationTaskConfig:
      pullBasedReplicationEnabled: true                 # switch on pull-based large-translog handling
      largeTranslogIndexName: ".replication.large.translogs"
      perPollRecordsFetchSize: 100
      pollConfig:
        type: ADAPTIVE
        minSleepTimeInMs: 500
        maxSleepTimeInMs: 5000
        delayMultiplier: 0.2
```

**Why the sink needs a source client.** Pull-based mode is the reason `EsReplicationSinkConnector`
requires **both** a sink `esClient` and a `sourceEsClient` (plus a `serverUrl`): the sink must be
able to reach back into the source cluster to fetch large translogs that never travelled through
Kafka. If you enable pull-based replication on the source, make sure the sink's `sourceEsClient` is
configured (`sourceEsConfiguration`) and the sink can network-reach the source cluster. On the
sink side you can also fetch a stored large translog on demand via
`ReplicationManager.getLargeTranslogFromDocument(documentId, requestToken)`.

---

## 8. Integrating the SINK connector

### 8.1 Build the connector

```java
import com.phonepe.platform.es.connector.sink.EsReplicationSinkConnector;

EsReplicationSinkConnector sinkConnector = EsReplicationSinkConnector.builder()
        .esClient(followerEsClient)                          // ESClient pointing at the SINK cluster
        .sourceEsClient(sourceEsClient)                      // ESClient pointing at the SOURCE cluster
        .replicationClusterController(clusterController)     // ReplicationClusterController (ZK impl)
        .metadataMessageQueueConsumer(metadataConsumer)      // MessageQueueConsumer<Metadata>
        .translogChangesQueueConsumerFactory(consumerFactory)// TranslogChangesQueueConsumerFactory
        .sinkConnectorConfig(sinkConnectorConfig)            // SinkConnectorConfig (below)
        .metricRegistry(metricRegistry)
        .sinkEventsPublisher(sinkEventsPublisher)            // SinkEventsPublisher
        .replicatorClusterInfo(clusterInfo)                  // role = SINK_CONNECTOR
        .objectMapper(objectMapper)
        .leaderElector(leaderElector)                        // LeaderElector — elects the lag-monitor instance
        .serverUrl(serverUrl)                                // this instance's base URL (large-translog fetch)
        .build();

sinkConnector.start();
```

Notable sink-specific dependencies:

- **`LeaderElector`** (required) — the sink elects one instance to run the
  replication lag monitor (see `replicationLagMonitorTaskConfig` in
  [`CONFIG_REFERENCE.md`](CONFIG_REFERENCE.md#replicationlagmonitortaskconfig-required)). Use
  `ZkLeaderElector` from `es-replicator-contrib`, built on the sink's `CuratorFramework`. All
  sink instances must use the same `clientId` so they compete for the same leadership.
- **Two ES clients** — one for the sink (follower) cluster, one for the source cluster. The
  `sourceEsClient` is used to **pull large translogs** directly from the source cluster under
  pull-based replication (see [§7.4](#74-pull-based-replication-large-translogs)); required
  whenever the source has `pullBasedReplicationEnabled: true`.
- **`TranslogChangesQueueConsumerFactory`** — a functional interface the sink calls to create one
  Kafka consumer per stream processor:

  ```java
  @FunctionalInterface
  public interface TranslogChangesQueueConsumerFactory {
      MessageQueueConsumer<TranslogChanges> create(String instanceId);
  }
  ```

  A typical implementation builds a `KafkaMessageQueueConsumer<TranslogChanges>` bound to the
  translog topic, one per processor (see `noOfTranslogStreamProcessors` in the config).

### 8.2 Wire the dependencies (Guice example)

```java
public class SinkConnectorModule extends AbstractModule {

    private final MetricRegistry metricRegistry;
    private final ReplicatorClusterInfo clusterInfo;            // role = SINK_CONNECTOR
    private final EsClientConfiguration sinkEsConfig;           // SINK cluster
    private final EsClientConfiguration sourceEsConfig;         // SOURCE cluster (large-translog pull)
    private final KafkaConsumerConfig translogConsumerConfig;   // translog-changes topic
    private final KafkaConsumerConfig metadataConsumerConfig;   // metadata topic

    @Provides @Singleton
    ESClient followerEsClient() {
        ESConnection c = new ESConnection(sinkEsConfig);
        return new ESRestClientImpl(c.createRestClientBuilder(), metricRegistry, clusterInfo);
    }

    @Provides @Singleton @Named("sourceEsClient")
    ESClient sourceEsClient() {
        ESConnection c = new ESConnection(sourceEsConfig);
        return new ESRestClientImpl(c.createRestClientBuilder(), metricRegistry, clusterInfo);
    }

    // MessageDeserializer is a functional interface; this uses Jackson.
    @Provides @Singleton
    TranslogChangesQueueConsumerFactory translogConsumerFactory(Vertx vertx, ObjectMapper mapper) {
        MessageDeserializer<TranslogChanges> deserializer = bytes -> read(mapper, bytes, TranslogChanges.class);
        return instanceId -> new KafkaMessageQueueConsumer<>(translogConsumerConfig, vertx, deserializer);
    }

    @Provides @Singleton
    MessageQueueConsumer<Metadata> metadataConsumer(Vertx vertx, ObjectMapper mapper) {
        MessageDeserializer<Metadata> deserializer = bytes -> read(mapper, bytes, Metadata.class);
        return new KafkaMessageQueueConsumer<>(metadataConsumerConfig, vertx, deserializer);
    }

    // Elects the single sink instance that runs the replication lag monitor.
    @Provides @Singleton
    LeaderElector leaderElector(@Named("kfkCurator") CuratorFramework curator) {
        return new ZkLeaderElector("<sink-lag-monitor>", curator);
    }

    private static <T> T read(ObjectMapper mapper, byte[] bytes, Class<T> type) {
        try {
            return mapper.readValue(bytes, type);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
```

### 8.3 Manage the lifecycle

```java
@Singleton
public class SinkConnectorManager implements Managed {
    private final EsReplicationSinkConnector connector;

    @Override public void start() throws Exception { connector.start(); }
    @Override public void stop()  throws Exception { connector.stop();  }

    public ReplicationManager getReplicationManager() {
        return connector.getReplicationManager();
    }
}
```

---

## 9. Configuration reference

The full, field-by-field configuration reference lives in a dedicated document:

**➡️ [Configuration reference (`CONFIG_REFERENCE.md`)](CONFIG_REFERENCE.md)**

It documents every replicator setting — the source/sink connector-mode configs,
poll strategies, Elasticsearch client config, Kafka producers/consumers, and the
`legacyTranslogSupportEnabled` backward-compatibility flag.

---

## 10. Driving replication (control APIs)

After construction, replication is driven through the manager returned by
`getReplicationManager()`. Expose these as REST endpoints in your host app if you want operational
control.

### Source — `SourceReplicationManager`

```java
SourceReplicationManager mgr = sourceConnector.getReplicationManager();

mgr.startReplication();                       // begin polling & publishing
mgr.stopReplication();
ReplicationAction status = mgr.getReplicationStatus();
AllIndicesCheckpoints cps = mgr.getAllIndicesCheckpointsInfo();

// Tag an index with its cluster role so the plugin tracks it
mgr.addClusterTypeToSettings("my-index-*", ClusterRole.SOURCE);

// Retention-lease housekeeping
mgr.retainLatestCheckpoints("perf-local-002", "my-index-*");
mgr.retainAndResetReplicationCheckpoints("my-index-*");
mgr.resetIndexReplicationCheckpoints(resetRequests);
```

### Sink — `ReplicationManager`

```java
ReplicationManager mgr = sinkConnector.getReplicationManager();

mgr.startReplication();                       // begin consuming & replaying
mgr.stopReplication();
ReplicationAction status = mgr.getReplicationStatus();
AllIndicesCheckpoints cps = mgr.getAllIndicesCheckpointsInfo();

mgr.replayTranslogChanges(translogChanges);   // manual replay (housekeeping)
mgr.getAllIndicesSyncedCheckpointInfo();
```

A typical operational rollout: install plugin on both clusters → start the sink connector and
call `startReplication()` → start the source connector and call `startReplication()`.

---

## 11. The `ESClient` REST client

`com.phonepe.platform.es.client.ESClient` is the thin REST wrapper the connectors use to talk to
the plugin. You can also use it directly for tooling/ops. Construct it via `ESConnection`:

```java
EsClientConfiguration cfg = EsClientConfiguration.builder()
        .hosts(List.of("localhost"))
        .port(9200)
        .userName("elastic")
        .password("<password>")
        .secure(false)
        .cluster("localhost")
        .build();

ESConnection connection = new ESConnection(cfg);
ESClient esClient = new ESRestClientImpl(
        connection.createRestClientBuilder(), metricRegistry, replicatorClusterInfo);
```

Selected methods:

```java
GetIndexAndShardsMetadataResponse md = esClient.getIndexAndShardsMetadata(metadataRequest);
EsGetTranslogChangesResponse changes = esClient.getShardTranslogs(getTranslogChangesRequest);
ReplayTranslogChangesResponse replay = esClient.replayShardChanges(replayRequest);
CreateIndexResponse created         = esClient.createIndex(createIndexRequest);
AllIndicesCheckpoints checkpoints   = esClient.getAllIndicesCheckpoints();
esClient.addOrRenewRetentionLease(leaseRequest);
```

Requests/responses are the DTOs in `replicator-models`
(`com.phonepe.platform.es.replicator.models.*`).

---

## 12. Local end-to-end setup

The repository ships a Docker-based local setup that builds the plugin and starts a **source**
cluster (port 9200) and a **sink** cluster (port 9202) with the plugin pre-installed:

```bash
cd dev-setup
./setup-es-clusters.sh

# verify
curl -u elastic:<password> http://localhost:9200/_cat/plugins?v
curl -u elastic:<password> http://localhost:9202/_cat/plugins?v
```

See [`dev-setup/DEV_SETUP.md`](../dev-setup/DEV_SETUP.md) for credentials and troubleshooting.
Point a source connector at `localhost:9200` and a sink connector at `localhost:9202`, provide a
local Kafka + Zookeeper, and you have a full replication pipeline.

---

## 13. Integration checklist

Cluster:

- [ ] Install `es-replication-plugin` on every node of both clusters and restart.
- [ ] Verify with `/_cat/plugins`.

Source connector:

- [ ] Add `es-connector-source`, `es-replicator-contrib`, `replicator-queue` dependencies.
- [ ] Provide `ESClient` (source cluster), `ReplicationClusterController`, `LeaderElector`,
  `ShardReplicationCheckpointStore` (ZK impls), two `MessageQueue`s (Kafka producers),
  `ReplicatorClusterInfo` (role `SOURCE_CONNECTOR`), `SourceEventsPublisher`,
  `IndexResourceRegistry`, `ObjectMapper`, `MetricRegistry`, `workerId`.
- [ ] Supply `SourceConnectorConfig` (index pattern, poll cadence, checkpoint flush).
- [ ] Start Zookeeper (Curator) first, then `EsReplicationSourceConnector.start()`.
- [ ] Call `getReplicationManager().startReplication()`.

Sink connector:

- [ ] Add `es-connector-sink`, `es-replicator-contrib`, `replicator-queue` dependencies.
- [ ] Provide **two** `ESClient`s (sink + source), `ReplicationClusterController`,
  `MessageQueueConsumer<Metadata>`, `TranslogChangesQueueConsumerFactory`,
  `ReplicatorClusterInfo` (role `SINK_CONNECTOR`), `SinkEventsPublisher`, `ObjectMapper`,
  `MetricRegistry`, `LeaderElector`, `serverUrl`.
- [ ] Supply `SinkConnectorConfig` (processor count, replay/index-creation retry, and the
  required `replicationLagMonitorTaskConfig`).
- [ ] Ensure consumer topics match the source producer topics.
- [ ] Start Zookeeper (Curator) first, then `EsReplicationSinkConnector.start()`.
- [ ] Call `getReplicationManager().startReplication()`.