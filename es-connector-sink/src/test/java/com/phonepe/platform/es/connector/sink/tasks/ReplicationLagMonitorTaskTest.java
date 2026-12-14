/*
 *  Copyright (c) 2024 Original Author(s), PhonePe India Pvt. Ltd.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package com.phonepe.platform.es.connector.sink.tasks;

import com.codahale.metrics.MetricRegistry;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.sink.config.ReplicationLagMonitorTaskConfig;
import com.phonepe.platform.es.connector.sink.events.SinkEventsPublisher;
import com.phonepe.platform.es.replicator.models.checkpoint.AllIndicesCheckpoints;
import com.phonepe.platform.es.replicator.models.checkpoint.IndexCheckpoints;
import com.phonepe.platform.es.replicator.models.checkpoint.ShardCheckpoint;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.events.models.ReplicationLagReportEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ReplicationLagMonitorTaskTest {

    @Mock
    private ESClient sinkEsClient;
    @Mock
    private ESClient sourceEsClient;
    @Mock
    private SinkEventsPublisher sinkEventsPublisher;

    private ReplicatorClusterInfo clusterInfo;

    @BeforeEach
    void setUp() {
        clusterInfo = ReplicatorClusterInfo.builder()
                .name("test-cluster")
                .clusterId("cid")
                .role(ReplicatorClusterInfo.Role.SINK_CONNECTOR)
                .instanceId("node-1")
                .build();
    }

    private ReplicationLagMonitorTask newTask(ReplicationLagMonitorTaskConfig config) {
        return new ReplicationLagMonitorTask(sinkEsClient, sourceEsClient, sinkEventsPublisher,
                new MetricRegistry(), clusterInfo, config);
    }

    private ReplicationLagMonitorTaskConfig defaultConfig() {
        return ReplicationLagMonitorTaskConfig.builder()
                .maxReplicationDelayMillis(120_000L)
                .pattern(Collections.singletonList(".*"))
                .excludePatterns(Collections.singletonList("\\..*"))
                .pollConfig(com.phonepe.plaftorm.es.replicator.commons.strategy.FixedTimeWaitPollConfig.builder()
                        .minSleepTimeInMs(60000)
                        .build())
                .build();
    }

    private ShardCheckpoint shard(String index, int shardId, long localCheckpoint) {
        return ShardCheckpoint.builder()
                .indexName(index)
                .indexUUID(index + "-uuid")
                .shardId(shardId)
                .localCheckpoint(localCheckpoint)
                .lastSyncedGlobalCheckpoint(localCheckpoint)
                .build();
    }

    private AllIndicesCheckpoints checkpoints(IndexCheckpoints... indices) {
        return AllIndicesCheckpoints.builder()
                .checkpointsMetadata(Arrays.asList(indices))
                .build();
    }


    @Test
    void skipsShardsMissingOnSourceToAvoidPhantomLag() throws Exception {
        // sink has shard1 but source does not -> shard1 must be skipped (no phantom lag)
        AllIndicesCheckpoints source = checkpoints(
                IndexCheckpoints.builder().indexName("orders")
                        .shardsCheckpointMetadata(List.of(shard("orders", 0, 1000)))
                        .build());
        AllIndicesCheckpoints sink = checkpoints(
                IndexCheckpoints.builder().indexName("orders")
                        .shardsCheckpointMetadata(Arrays.asList(shard("orders", 0, 1000), shard("orders", 1, 0)))
                        .build());

        when(sourceEsClient.getAllIndicesCheckpoints()).thenReturn(source);
        when(sinkEsClient.getAllIndicesCheckpoints()).thenReturn(sink);

        ReplicationLagMonitorTask task = newTask(defaultConfig());

        int reported = task.poll(null, null);

        assertEquals(0, reported);
        verify(sinkEventsPublisher, never()).fireReplicationLagReportEvent(any());
    }

    @Test
    void includePatternRestrictsToConfiguredIndices() throws Exception {
        AtomicLong now = new AtomicLong(0L);
        // Poll 1 @ t=0: both indices have the source ahead of the sink -> probes armed.
        AllIndicesCheckpoints sourceP1 = checkpoints(
                IndexCheckpoints.builder().indexName("orders")
                        .shardsCheckpointMetadata(List.of(shard("orders", 0, 5000))).build(),
                IndexCheckpoints.builder().indexName("audit")
                        .shardsCheckpointMetadata(List.of(shard("audit", 0, 5000))).build());
        AllIndicesCheckpoints sinkP1 = checkpoints(
                IndexCheckpoints.builder().indexName("orders")
                        .shardsCheckpointMetadata(List.of(shard("orders", 0, 0))).build(),
                IndexCheckpoints.builder().indexName("audit")
                        .shardsCheckpointMetadata(List.of(shard("audit", 0, 0))).build());
        // Poll 2 @ t=130s: both are still behind their poll-1 targets -> probes breach the 120s threshold.
        AllIndicesCheckpoints sourceP2 = checkpoints(
                IndexCheckpoints.builder().indexName("orders")
                        .shardsCheckpointMetadata(List.of(shard("orders", 0, 9000))).build(),
                IndexCheckpoints.builder().indexName("audit")
                        .shardsCheckpointMetadata(List.of(shard("audit", 0, 9000))).build());
        AllIndicesCheckpoints sinkP2 = checkpoints(
                IndexCheckpoints.builder().indexName("orders")
                        .shardsCheckpointMetadata(List.of(shard("orders", 0, 100))).build(),
                IndexCheckpoints.builder().indexName("audit")
                        .shardsCheckpointMetadata(List.of(shard("audit", 0, 100))).build());

        when(sourceEsClient.getAllIndicesCheckpoints()).thenReturn(sourceP1).thenReturn(sourceP2);
        when(sinkEsClient.getAllIndicesCheckpoints()).thenReturn(sinkP1).thenReturn(sinkP2);

        ReplicationLagMonitorTaskConfig config = defaultConfig();
        config.setPattern(List.of("orders.*"));

        ReplicationLagMonitorTask task = spy(newTask(config));
        doAnswer(inv -> now.get()).when(task).currentTimeMillis();

        task.poll(null, null);   // t=0: arm probe for orders (audit is excluded by the include pattern)
        now.set(130_000L);
        task.poll(null, null);   // t=130s: orders probe unresolved and > 120s -> only orders reported

        verify(sinkEventsPublisher).fireReplicationLagReportEvent(
                argThat(e -> "orders".equals(e.getIndexName())));
        verify(sinkEventsPublisher, never()).fireReplicationLagReportEvent(
                argThat(e -> "audit".equals(e.getIndexName())));
    }

    @Test
    void probeResolvingWithinThresholdDoesNotAlert() throws Exception {
        // RPS-invariance: a shard can be a huge count backlog behind at high ingestion and still be healthy,
        // because the snapshotted source position lands on the sink well within the delay threshold.
        AtomicLong now = new AtomicLong(0L);

        AllIndicesCheckpoints sourceP1 = checkpoints(IndexCheckpoints.builder().indexName("orders")
                .shardsCheckpointMetadata(List.of(shard("orders", 0, 1_000_000L))).build());
        AllIndicesCheckpoints sinkP1 = checkpoints(IndexCheckpoints.builder().indexName("orders")
                .shardsCheckpointMetadata(List.of(shard("orders", 0, 900_000L))).build());
        // Poll 2 @ t=30s: high RPS pushed source far ahead, but the sink reached the poll-1 target (1_000_000).
        AllIndicesCheckpoints sourceP2 = checkpoints(IndexCheckpoints.builder().indexName("orders")
                .shardsCheckpointMetadata(List.of(shard("orders", 0, 2_000_000L))).build());
        AllIndicesCheckpoints sinkP2 = checkpoints(IndexCheckpoints.builder().indexName("orders")
                .shardsCheckpointMetadata(List.of(shard("orders", 0, 1_050_000L))).build());

        when(sourceEsClient.getAllIndicesCheckpoints()).thenReturn(sourceP1).thenReturn(sourceP2);
        when(sinkEsClient.getAllIndicesCheckpoints()).thenReturn(sinkP1).thenReturn(sinkP2);

        ReplicationLagMonitorTask task = spy(newTask(defaultConfig()));
        doAnswer(inv -> now.get()).when(task).currentTimeMillis();

        task.poll(null, null); // t=0: arm probe(target=1_000_000)
        now.set(30_000L);
        task.poll(null, null); // t=30s: sink reached target -> resolved in 30s (< 120s), re-armed; no alert

        // 100k+ backlog, high RPS, but the position landed in 30s -> healthy, never alert.
        verify(sinkEventsPublisher, never()).fireReplicationLagReportEvent(any());
    }

    @Test
    void probeAlertsWhenSinkStaysBehindBeyondThreshold() throws Exception {
        // The sink never reaches the snapshotted source position within the threshold -> alert WHILE waiting,
        // driven purely by wall-clock elapsed time (RPS-invariant).
        AtomicLong now = new AtomicLong(0L);

        AllIndicesCheckpoints sourceP1 = checkpoints(IndexCheckpoints.builder().indexName("orders")
                .shardsCheckpointMetadata(List.of(shard("orders", 0, 1000L))).build());
        AllIndicesCheckpoints sinkP1 = checkpoints(IndexCheckpoints.builder().indexName("orders")
                .shardsCheckpointMetadata(List.of(shard("orders", 0, 500L))).build());
        // Poll 2 @ t=130s: source advanced, but the sink is still below the poll-1 target (1000).
        AllIndicesCheckpoints sourceP2 = checkpoints(IndexCheckpoints.builder().indexName("orders")
                .shardsCheckpointMetadata(List.of(shard("orders", 0, 2000L))).build());
        AllIndicesCheckpoints sinkP2 = checkpoints(IndexCheckpoints.builder().indexName("orders")
                .shardsCheckpointMetadata(List.of(shard("orders", 0, 600L))).build());

        when(sourceEsClient.getAllIndicesCheckpoints()).thenReturn(sourceP1).thenReturn(sourceP2);
        when(sinkEsClient.getAllIndicesCheckpoints()).thenReturn(sinkP1).thenReturn(sinkP2);

        ReplicationLagMonitorTask task = spy(newTask(defaultConfig()));
        doAnswer(inv -> now.get()).when(task).currentTimeMillis();

        task.poll(null, null); // t=0: arm probe(target=1000), not breached yet
        verify(sinkEventsPublisher, never()).fireReplicationLagReportEvent(any());

        now.set(130_000L);
        task.poll(null, null); // t=130s: probe unresolved and 130s > 120s -> alert now

        ArgumentCaptor<ReplicationLagReportEvent> captor = ArgumentCaptor.forClass(ReplicationLagReportEvent.class);
        verify(sinkEventsPublisher).fireReplicationLagReportEvent(captor.capture());

        ReplicationLagReportEvent event = captor.getValue();
        assertEquals("orders", event.getIndexName());
        assertEquals(1, event.getDelayedShardCount());
        assertEquals(130_000L, event.getMaxReplicationDelayMillis());
    }

    @Test
    void firesStartedEventOnInit() {
        ReplicationLagMonitorTask task = newTask(defaultConfig());

        task.init();

        verify(sinkEventsPublisher).fireReplicationLagMonitorStartedEvent();
    }

    @Test
    void firesStoppedEventOnCleanup() {
        ReplicationLagMonitorTask task = newTask(defaultConfig());

        task.cleanup();

        verify(sinkEventsPublisher).fireReplicationLagMonitorStoppedEvent();
    }

    @Test
    void firesFailedEventWhenPollThrows() throws Exception {
        when(sourceEsClient.getAllIndicesCheckpoints()).thenThrow(new java.io.IOException("boom"));

        ReplicationLagMonitorTask task = newTask(defaultConfig());

        int reported = task.poll(null, null);

        assertEquals(0, reported);
        verify(sinkEventsPublisher).fireReplicationLagMonitorFailedEvent("boom");
        verify(sinkEventsPublisher, never()).fireReplicationLagReportEvent(any());
    }

    @Test
    void firesFailedEventWhenSourceCheckpointsUnavailable() throws Exception {
        when(sourceEsClient.getAllIndicesCheckpoints()).thenReturn(null);

        ReplicationLagMonitorTask task = newTask(defaultConfig());

        int reported = task.poll(null, null);

        assertEquals(0, reported);
        verify(sinkEventsPublisher).fireReplicationLagMonitorFailedEvent(
                "source checkpoints unavailable; skipping replication lag computation");
    }

    @Test
    void firesFailedEventWhenSinkCheckpointsUnavailable() throws Exception {
        when(sourceEsClient.getAllIndicesCheckpoints()).thenReturn(
                checkpoints(IndexCheckpoints.builder().indexName("orders")
                        .shardsCheckpointMetadata(List.of(shard("orders", 0, 1000))).build()));
        when(sinkEsClient.getAllIndicesCheckpoints()).thenReturn(null);

        ReplicationLagMonitorTask task = newTask(defaultConfig());

        int reported = task.poll(null, null);

        assertEquals(0, reported);
        verify(sinkEventsPublisher).fireReplicationLagMonitorFailedEvent(
                "sink checkpoints unavailable; skipping replication lag computation");
    }
}
