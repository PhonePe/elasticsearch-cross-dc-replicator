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

package com.phonepe.platform.es.connector.source.tasks;

import com.codahale.metrics.MetricRegistry;
import com.phonepe.plaftorm.es.replicator.commons.job.JobContext;
import com.phonepe.plaftorm.es.replicator.commons.job.JobResponseCombiner;
import com.phonepe.plaftorm.es.replicator.commons.strategy.FixedTimeWaitPollConfig;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.source.checkpoint.ShardsReplicationCheckpointManager;
import com.phonepe.platform.es.connector.source.config.ShardRetentionLeaseMonitorTaskConfig;
import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import com.phonepe.platform.es.connector.source.managers.SourceReplicationManager;
import com.phonepe.platform.es.connector.source.managers.TasksManager;
import com.phonepe.platform.es.connector.source.models.ShardReplicateRequest;
import com.phonepe.platform.es.replicator.models.EsShardRouting;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.exceptions.ReplicatorError;
import com.phonepe.platform.es.replicator.models.leases.ESRetentionLease;
import com.phonepe.platform.es.replicator.models.replication.ReplicationCommand;
import io.appform.signals.signals.ConsumingSyncSignal;
import org.elasticsearch.client.ResponseException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class ShardRetentionLeaseMonitorTaskTest {

    @Mock
    private ESClient esClient;

    @Mock
    private MetricRegistry metricRegistry;

    @Mock
    private ReplicatorClusterInfo replicatorClusterInfo;

    @Mock
    private SourceReplicationManager sourceReplicationManager;

    @Mock
    private TasksManager tasksManager;

    @Mock
    private SourceEventsPublisher sourceEventsPublisher;

    @Mock
    private ShardsReplicationCheckpointManager checkpointManager;

    @Mock
    private ShardRetentionLeaseMonitorTaskConfig taskConfig;

    @Mock
    private FixedTimeWaitPollConfig pollConfig;

    @Mock
    private JobContext<Void> jobContext;

    @Mock
    private JobResponseCombiner<Void> responseCombiner;

    @Mock
    private ConsumingSyncSignal<ReplicationCommand> onConnectorStateChange;

    private ShardReplicateRequest shardReplicateRequest;
    private ShardRetentionLeaseMonitorTask monitorTask;

    private static final String INDEX_NAME = "test-index";
    private static final int SHARD_ID = 0;
    private static final String NODE_ID = "node-1";

    @BeforeEach
    void setUp() {
        final EsShardRouting shardRouting = EsShardRouting.builder()
                .indexName(INDEX_NAME)
                .shardId(SHARD_ID)
                .build();

        shardReplicateRequest = ShardReplicateRequest.builder()
                .shardRouting(shardRouting)
                .currentNodeId(NODE_ID)
                .indexMetadata(mock(com.phonepe.platform.es.replicator.models.EsIndexMetadata.class))
                .build();

        when(taskConfig.getPollConfig()).thenReturn(pollConfig);
        when(taskConfig.getAlertThresholdInMinutes()).thenReturn(10);
        when(sourceReplicationManager.getOnConnectorStateChange()).thenReturn(onConnectorStateChange);

        monitorTask = ShardRetentionLeaseMonitorTask.builder()
                .shardReplicateRequest(shardReplicateRequest)
                .esClient(esClient)
                .metricRegistry(metricRegistry)
                .replicatorClusterInfo(replicatorClusterInfo)
                .tasksManager(tasksManager)
                .sourceEventsPublisher(sourceEventsPublisher)
                .checkpointManager(checkpointManager)
                .taskConfig(taskConfig)
                .build();
    }

    @Test
    void testJobId() {
        final String expectedJobId = ShardRetentionLeaseMonitorTask.class.getSimpleName() + ":" + shardReplicateRequest.getShardId() + ":0";
        assertEquals(expectedJobId, monitorTask.jobId());
    }

    @Test
    void testInit() {
        monitorTask.init();

        verify(sourceEventsPublisher).fireShardLeaseMonitoringStartedEvent(
                shardReplicateRequest.getShardId(),
                NODE_ID
        );
    }

    @Test
    void testPollWithHealthyLease() throws Exception {
        // Arrange
        final long currentTime = System.currentTimeMillis();
        final ESRetentionLease lease = buildRetentionLease(100L, 50L, currentTime - 60000);

        when(esClient.getShardRetentionLease(INDEX_NAME, SHARD_ID))
                .thenReturn(Optional.of(lease));

        // Act
        final int result = monitorTask.poll(jobContext, responseCombiner);

        // Assert
        assertEquals(0, result);
        verify(esClient).getShardRetentionLease(INDEX_NAME, SHARD_ID);
        verifyNoInteractions(sourceEventsPublisher);
    }

    @Test
    void testPollWithStaleLease() throws Exception {
        // Arrange
        final long currentTime = System.currentTimeMillis();
        final long staleTimestamp = currentTime - (11 * 60 * 1000);
        final ESRetentionLease lease1 = buildRetentionLease(100L, 50L, staleTimestamp);
        final ESRetentionLease lease2 = buildRetentionLease(100L, 50L, staleTimestamp);
        final ESRetentionLease lease3 = buildRetentionLease(100L, 50L, staleTimestamp);

        when(esClient.getShardRetentionLease(INDEX_NAME, SHARD_ID))
                .thenReturn(Optional.of(lease1))
                .thenReturn(Optional.of(lease2))
                .thenReturn(Optional.of(lease3));

        // Act
        monitorTask.poll(jobContext, responseCombiner);
        verifyNoInteractions(sourceEventsPublisher);

        monitorTask.poll(jobContext, responseCombiner);
        verify(sourceEventsPublisher, never()).fireStaleShardLeaseDetectedEvent(any(), any(), anyLong(), anyLong(), anyLong());

        monitorTask.poll(jobContext, responseCombiner);

        // Assert
        verify(sourceEventsPublisher).fireStaleShardLeaseDetectedEvent(
                eq(shardReplicateRequest.getShardId()),
                eq(NODE_ID),
                anyLong(),
                eq(100L),
                eq(50L)
        );
    }

    @Test
    void testPollWithMissingLease() throws Exception {
        // Arrange
        when(esClient.getShardRetentionLease(INDEX_NAME, SHARD_ID))
                .thenReturn(Optional.empty());

        // Act
        monitorTask.poll(jobContext, responseCombiner);

        // Assert
        verifyNoInteractions(sourceEventsPublisher);

        // Act
        monitorTask.poll(jobContext, responseCombiner);

        // Assert
        verifyNoInteractions(sourceEventsPublisher);
    }

    @Test
    void testPollWithLocalCheckpointBelowRetainingSeqNo() throws Exception {
        // Arrange
        final long currentTime = System.currentTimeMillis();
        final long staleTimestamp = currentTime - (11 * 60 * 1000);
        final ESRetentionLease lease = buildRetentionLease(50L, 100L, staleTimestamp);

        when(esClient.getShardRetentionLease(INDEX_NAME, SHARD_ID))
                .thenReturn(Optional.of(lease));

        // Act
        monitorTask.poll(jobContext, responseCombiner);
        monitorTask.poll(jobContext, responseCombiner);

        // Assert
        verifyNoInteractions(sourceEventsPublisher);
    }

    @Test
    void testPollWithRetainingSeqNoChanged() throws Exception {
        // Arrange
        final long currentTime = System.currentTimeMillis();
        final long staleTimestamp = currentTime - (11 * 60 * 1000);
        final ESRetentionLease lease1 = buildRetentionLease(100L, 50L, staleTimestamp);
        final ESRetentionLease lease2 = buildRetentionLease(100L, 60L, staleTimestamp);

        when(esClient.getShardRetentionLease(INDEX_NAME, SHARD_ID))
                .thenReturn(Optional.of(lease1))
                .thenReturn(Optional.of(lease2));

        // Act
        monitorTask.poll(jobContext, responseCombiner);
        monitorTask.poll(jobContext, responseCombiner);

        // Assert
        verifyNoInteractions(sourceEventsPublisher);
    }

    @Test
    void testPollWithExceptionHandling() throws Exception {
        // Arrange
        when(esClient.getShardRetentionLease(INDEX_NAME, SHARD_ID))
                .thenThrow(new RuntimeException("Connection error"));

        // Act & Assert - Exception should be propagated as ReplicatorError
            assertThrows(ReplicatorError.class, () -> monitorTask.poll(jobContext, responseCombiner));

            // Expected - verify the failure event was fired
            verify(sourceEventsPublisher).fireShardLeaseMonitoringFailedEvent(
                    eq(shardReplicateRequest.getShardId()),
                    eq(NODE_ID),
                    eq("Connection error")
            );
    }

    @Test
    void testPollWithNoSuchIndexException() throws Exception {
        final ResponseException responseException = mock(ResponseException.class);
        when(responseException.getMessage()).thenReturn("no such index [" + INDEX_NAME + "]");

        when(esClient.getShardRetentionLease(INDEX_NAME, SHARD_ID))
                .thenThrow(responseException);

        // Act
        final int result = monitorTask.poll(jobContext, responseCombiner);

        // Assert
        assertEquals(0, result);
        verify(sourceEventsPublisher).fireShardLeaseMonitoringFailedEvent(
                eq(shardReplicateRequest.getShardId()),
                eq(NODE_ID),
                any()
        );
        verify(tasksManager).cancel(monitorTask.jobId());
        verify(sourceEventsPublisher).fireShardLeaseMonitoringStoppedEvent(
                shardReplicateRequest.getShardId(),
                NODE_ID
        );
    }

    @Test
    void testPollWithLeaseTimestampProgressing() throws Exception {
        // Arrange
        final long currentTime = System.currentTimeMillis();
        final ESRetentionLease lease1 = buildRetentionLease(100L, 50L, currentTime - (11 * 60 * 1000));
        final ESRetentionLease lease2 = buildRetentionLease(100L, 50L, currentTime - 60000); // Recently updated

        when(esClient.getShardRetentionLease(INDEX_NAME, SHARD_ID))
                .thenReturn(Optional.of(lease1))
                .thenReturn(Optional.of(lease2));

        // Act
        monitorTask.poll(jobContext, responseCombiner);
        monitorTask.poll(jobContext, responseCombiner);

        // Assert
        verifyNoInteractions(sourceEventsPublisher);
    }

    @Test
    void testCancel() {
        monitorTask.cancel();

        verify(sourceEventsPublisher).fireShardLeaseMonitoringStoppedEvent(
                shardReplicateRequest.getShardId(),
                NODE_ID
        );
        verify(tasksManager).cancel(monitorTask.jobId());
    }

    private ESRetentionLease buildRetentionLease(long localCheckpoint, long retainingSeqNo, long timestamp) {
        return ESRetentionLease.builder()
                .leaseId("esr-" + INDEX_NAME + "-lease")
                .source("esr")
                .retainingSeqNo(retainingSeqNo)
                .timestamp(timestamp)
                .localCheckpoint(localCheckpoint)
                .build();
    }
}


