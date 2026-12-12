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

import com.codahale.metrics.Meter;
import com.codahale.metrics.MetricRegistry;
import com.phonepe.plaftorm.es.replicator.commons.job.JobContext;
import com.phonepe.plaftorm.es.replicator.commons.job.JobResponseCombiner;
import com.phonepe.plaftorm.es.replicator.commons.strategy.FixedTimeWaitPollConfig;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.source.checkpoint.ShardsReplicationCheckpointManager;
import com.phonepe.platform.es.connector.source.config.ShardRetentionLeaseRenewalTaskConfig;
import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import com.phonepe.platform.es.connector.source.exceptions.RetentionLeaseRenewFailedException;
import com.phonepe.platform.es.connector.source.managers.SourceReplicationManager;
import com.phonepe.platform.es.connector.source.managers.TasksManager;
import com.phonepe.platform.es.connector.source.metrics.SourceMetricsHandler;
import com.phonepe.platform.es.connector.source.models.ShardReplicateRequest;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpoint;
import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import com.phonepe.platform.es.replicator.models.EsShardRouting;
import com.phonepe.platform.es.replicator.models.ShardId;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.exceptions.ReplicatorError;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewRetentionLeaseRequest;
import com.phonepe.platform.es.replicator.models.replication.ReplicationCommand;
import io.appform.signals.signals.ConsumingSyncSignal;
import org.elasticsearch.client.ResponseException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import java.util.Optional;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class ShardRetentionLeaseRenewalTaskTest {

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
    private SourceMetricsHandler sourceMetricsHandler;
    @Mock
    private ShardRetentionLeaseRenewalTaskConfig taskConfig;
    @Mock
    private ConsumingSyncSignal<ReplicationCommand> connectorStateSignal;
    @Mock
    private JobContext<Void> jobContext;
    @Mock
    private JobResponseCombiner<Void> jobResponseCombiner;

    private ShardReplicateRequest shardReplicateRequest;
    private ShardRetentionLeaseRenewalTask task;
    private ShardId shardId;

    private static final String INDEX_NAME = "test-index";
    private static final String INDEX_UUID = "test-uuid-123";
    private static final int SHARD_ID_INT = 0;
    private static final String NODE_ID = "node-1";
    private static final long SEQUENCE_NUMBER = 100L;

    @BeforeEach
    void setUp() {
        // Mock MetricRegistry to return a mock Meter
        final Meter mockMeter = mock(Meter.class);
        when(metricRegistry.meter(anyString())).thenReturn(mockMeter);

        // Mock ReplicatorClusterInfo
        when(replicatorClusterInfo.getClusterId()).thenReturn("test-cluster");
        when(replicatorClusterInfo.getName()).thenReturn("test-cluster");

        // Create poll config
        final FixedTimeWaitPollConfig pollConfig = FixedTimeWaitPollConfig.builder()
                .jitterInMs(1000)
                .minSleepTimeInMs(1000)
                .build();
        when(taskConfig.getPollConfig()).thenReturn(pollConfig);

        // Create test data
        final EsIndexMetadata indexMetadata = EsIndexMetadata.builder()
                .indexName(INDEX_NAME)
                .indexUUID(INDEX_UUID)
                .build();

        final EsShardRouting shardRouting = EsShardRouting.builder()
                .indexName(INDEX_NAME)
                .shardId(SHARD_ID_INT)
                .nodeId(NODE_ID)
                .primary(true)
                .state("STARTED")
                .active(true)
                .assignedToNode(true)
                .build();

        shardId = ShardId.of(INDEX_NAME, SHARD_ID_INT);

        shardReplicateRequest = ShardReplicateRequest.builder()
                .indexMetadata(indexMetadata)
                .shardRouting(shardRouting)
                .currentNodeId(NODE_ID)
                .build();

        // Create task
        task = ShardRetentionLeaseRenewalTask.builder()
                .shardReplicateRequest(shardReplicateRequest)
                .esClient(esClient)
                .metricRegistry(metricRegistry)
                .replicatorClusterInfo(replicatorClusterInfo)
                .tasksManager(tasksManager)
                .sourceEventsPublisher(sourceEventsPublisher)
                .checkpointManager(checkpointManager)
                .sourceMetricsHandler(sourceMetricsHandler)
                .taskConfig(taskConfig)
                .build();
    }

    @Test
    void testJobId() {
        // Arrange
        final String expectedJobId = ShardRetentionLeaseRenewalTask.class.getSimpleName() + ":"  + shardReplicateRequest.getShardId() + ":0";

        // Act
        final String actualJobId = task.jobId();

        // Assert
        assertEquals(expectedJobId, actualJobId);
    }

    @Test
    void testInit() {
        // Arrange
        when(sourceReplicationManager.getOnConnectorStateChange()).thenReturn(connectorStateSignal);

        // Act
        task.init();

        // Assert
        verify(sourceEventsPublisher).fireShardLeaseRenewalStartedEvent(shardReplicateRequest.getShardId(), NODE_ID);
    }

    @Test
    void testPollSuccessfulLeaseRenewal() throws Exception {
        // Arrange
        final ShardReplicationCheckpoint checkpoint = ShardReplicationCheckpoint.builder()
                .sequence(SEQUENCE_NUMBER)
                .build();
        when(checkpointManager.getLastFlushedCheckpoint(shardId)).thenReturn(Optional.of(checkpoint));

        // Act
        final int result = task.poll(jobContext, jobResponseCombiner);

        // Assert
        assertEquals(0, result);

        final ArgumentCaptor<AddOrRenewRetentionLeaseRequest> captor =
                ArgumentCaptor.forClass(AddOrRenewRetentionLeaseRequest.class);
        verify(esClient).addOrRenewRetentionLease(captor.capture());

        final AddOrRenewRetentionLeaseRequest request = captor.getValue();
        assertEquals("test-cluster", request.getClusterId());
        assertEquals(INDEX_NAME, request.getIndexName());
        assertEquals(INDEX_UUID, request.getIndexUUID());
        assertEquals(SHARD_ID_INT, request.getShardId());
        assertEquals(SEQUENCE_NUMBER, request.getRetainingSequenceNumber());

        verify(sourceMetricsHandler).recordRetentionLeaseRenewal(INDEX_NAME, SHARD_ID_INT, SEQUENCE_NUMBER);
        verify(sourceEventsPublisher, never()).fireShardLeaseRenewalFailedEvent(any(), any(), any());
    }

    @Test
    void testPollNoCheckpointFoundReturnsZero() {
        // Arrange
        when(checkpointManager.getLastFlushedCheckpoint(shardId))
                .thenReturn(Optional.empty());

        // Act
        final int result = task.poll(jobContext, jobResponseCombiner);

        // Assert
        assertEquals(0, result);
        verify(sourceEventsPublisher, never()).fireShardLeaseRenewalFailedEvent(any(), any(), any());
    }

    @Test
    void testPollLeaseRenewalFailureThrowsException() throws Exception {
        // Arrange
        final ShardReplicationCheckpoint checkpoint = ShardReplicationCheckpoint.builder()
                .sequence(SEQUENCE_NUMBER)
                .build();
        when(checkpointManager.getLastFlushedCheckpoint(shardId))
                .thenReturn(Optional.of(checkpoint));

        final Exception testException = new RuntimeException("Test failure");
        doThrow(new RetentionLeaseRenewFailedException("Failed to renew", testException))
                .when(esClient).addOrRenewRetentionLease(any());

        // Act & Assert
        assertThrows(ReplicatorError.class, () -> task.poll(jobContext, jobResponseCombiner));

        verify(sourceEventsPublisher).fireShardLeaseRenewalFailedEvent(any(), any(), any());
        verify(sourceMetricsHandler, never()).recordRetentionLeaseRenewal(any(), anyInt(), anyLong());
    }

    @Test
    void testPollWithResponseExceptionContainingNoSuchIndexCancelsTask() throws Exception {
        // Arrange
        final ShardReplicationCheckpoint checkpoint = ShardReplicationCheckpoint.builder()
                .sequence(SEQUENCE_NUMBER)
                .build();
        when(checkpointManager.getLastFlushedCheckpoint(shardId))
                .thenReturn(Optional.of(checkpoint));

        final ResponseException responseException = mock(ResponseException.class);
        when(responseException.getMessage()).thenReturn("no such index");
        doThrow(responseException).when(esClient).addOrRenewRetentionLease(any());

        // Act
        final int result = task.poll(jobContext, jobResponseCombiner);

        // Assert
        assertEquals(0, result);
        verify(sourceEventsPublisher).fireShardLeaseRenewalFailedEvent(any(), any(), any());
        verify(tasksManager).cancel(task.jobId());
    }

    @Test
    void testPollWithResponseExceptionNotContainingNoSuchIndexThrowsException() throws Exception {
        // Arrange
        final ShardReplicationCheckpoint checkpoint = ShardReplicationCheckpoint.builder()
                .sequence(SEQUENCE_NUMBER)
                .build();
        when(checkpointManager.getLastFlushedCheckpoint(shardId))
                .thenReturn(Optional.of(checkpoint));

        final ResponseException responseException = mock(ResponseException.class);
        when(responseException.getMessage()).thenReturn("some other error");
        final RetentionLeaseRenewFailedException renewException =
                new RetentionLeaseRenewFailedException("Failed", responseException);
        doThrow(renewException).when(esClient).addOrRenewRetentionLease(any());

        // Act & Assert
        assertThrows(ReplicatorError.class, () -> task.poll(jobContext, jobResponseCombiner));

        verify(sourceEventsPublisher).fireShardLeaseRenewalFailedEvent(any(), any(), any());
        verify(tasksManager, never()).cancel(task.jobId());
    }

    @Test
    void testPollMultipleTimesWithIncreasingSequenceNumbers() throws Exception {
        // Arrange
        // First poll with sequence number 100
        final ShardReplicationCheckpoint checkpoint1 = ShardReplicationCheckpoint.builder()
                .sequence(100L)
                .build();
        when(checkpointManager.getLastFlushedCheckpoint(shardId))
                .thenReturn(Optional.of(checkpoint1));

        // Act
        task.poll(jobContext, jobResponseCombiner);

        // Assert
        verify(esClient, times(1)).addOrRenewRetentionLease(any());
        verify(sourceMetricsHandler).recordRetentionLeaseRenewal(INDEX_NAME, SHARD_ID_INT, 100L);

        // Arrange
        // Second poll with sequence number 200
        final ShardReplicationCheckpoint checkpoint2 = ShardReplicationCheckpoint.builder()
                .sequence(200L)
                .build();
        when(checkpointManager.getLastFlushedCheckpoint(shardId))
                .thenReturn(Optional.of(checkpoint2));

        // Act
        task.poll(jobContext, jobResponseCombiner);

        // Assert
        verify(esClient, times(2)).addOrRenewRetentionLease(any());
        verify(sourceMetricsHandler).recordRetentionLeaseRenewal(INDEX_NAME, SHARD_ID_INT, 200L);
    }

    @Test
    void testCancel() {
        // Act
        task.cancel();

        // Assert
        verify(sourceEventsPublisher).fireShardLeaseRenewalStoppedEvent(shardReplicateRequest.getShardId(), NODE_ID);
        verify(tasksManager).cancel(task.jobId());
    }

    @Test
    void testPollWithSameSequenceNumberRenewsLease() throws Exception {
        // Arrange
        // First poll with sequence number 100
        final ShardReplicationCheckpoint checkpoint1 = ShardReplicationCheckpoint.builder()
                .sequence(100L)
                .build();
        when(checkpointManager.getLastFlushedCheckpoint(shardId))
                .thenReturn(Optional.of(checkpoint1));

        // Act
        task.poll(jobContext, jobResponseCombiner);

        // Assert
        verify(esClient, times(1)).addOrRenewRetentionLease(any());
        verify(sourceMetricsHandler).recordRetentionLeaseRenewal(INDEX_NAME, SHARD_ID_INT, 100L);

        // Arrange
        // Second poll with same sequence number 100
        final ShardReplicationCheckpoint checkpoint2 = ShardReplicationCheckpoint.builder()
                .sequence(100L)
                .build();
        when(checkpointManager.getLastFlushedCheckpoint(shardId))
                .thenReturn(Optional.of(checkpoint2));

        // Act
        task.poll(jobContext, jobResponseCombiner);

        // Assert
        verify(esClient, times(2)).addOrRenewRetentionLease(any());
        verify(sourceMetricsHandler, times(2)).recordRetentionLeaseRenewal(INDEX_NAME, SHARD_ID_INT, 100L);
    }
}
