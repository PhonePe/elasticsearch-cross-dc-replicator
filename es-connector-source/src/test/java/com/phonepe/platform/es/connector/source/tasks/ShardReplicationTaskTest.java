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
import com.fasterxml.jackson.databind.ObjectMapper;
import com.phonepe.plaftorm.es.replicator.commons.queue.MessageQueue;
import com.phonepe.plaftorm.es.replicator.commons.queue.WriteResult;
import com.phonepe.plaftorm.es.replicator.commons.strategy.FixedTimeWaitPollConfig;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.source.checkpoint.CheckpointFlushStrategy;
import com.phonepe.platform.es.connector.source.checkpoint.ShardsReplicationCheckpointManager;
import com.phonepe.platform.es.connector.source.config.ShardReplicationTaskConfig;
import com.phonepe.platform.es.connector.source.config.TranslogBatchFragmentationConfig;
import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import com.phonepe.platform.es.connector.source.exceptions.CheckpointFlushStrategyMissingException;
import com.phonepe.platform.es.connector.source.exceptions.EpochFencedException;
import com.phonepe.platform.es.connector.source.exceptions.TranslogChangesWriteFailException;
import com.phonepe.platform.es.connector.source.factories.ShardRetentionLeaseMonitorTaskFactory;
import com.phonepe.platform.es.connector.source.factories.ShardRetentionLeaseRenewalTaskFactory;
import com.phonepe.platform.es.connector.source.managers.SourceReplicationManager;
import com.phonepe.platform.es.connector.source.managers.TasksManager;
import com.phonepe.platform.es.connector.source.metrics.SourceMetricsHandler;
import com.phonepe.platform.es.connector.source.models.ShardReplicateRequest;
import com.phonepe.platform.es.replicator.models.EsGetTranslogChangesResponse;
import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import com.phonepe.platform.es.replicator.models.EsShardRouting;
import com.phonepe.platform.es.replicator.models.GetTranslogChangesRequest;
import com.phonepe.platform.es.replicator.models.SerializedTranslog;
import com.phonepe.platform.es.replicator.models.StoreLargeTranslogRequest;
import com.phonepe.platform.es.replicator.models.StoreLargeTranslogResponse;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.io.IOException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class ShardReplicationTaskTest {

    @Mock
    private ShardsReplicationCheckpointManager shardsReplicationCheckpointManager;
    @Mock
    private ESClient esClient;
    @Mock
    private MessageQueue<TranslogChanges> messageQueue;
    @Mock
    private ShardReplicationTaskConfig taskConfig;
    @Mock
    private SourceReplicationManager sourceReplicationManager;
    @Mock
    private TasksManager tasksManager;
    @Mock
    private SourceMetricsHandler metricsHandler;
    @Mock
    private MetricRegistry metricRegistry;
    @Mock
    private ReplicatorClusterInfo replicatorClusterInfo;
    @Mock
    private SourceEventsPublisher sourceEventsPublisher;
    @Mock
    private CheckpointFlushStrategy checkpointFlushStrategy;
    @Mock
    private ShardRetentionLeaseRenewalTaskFactory shardRetentionLeaseRenewalTaskFactory;
    @Mock
    private ShardRetentionLeaseMonitorTaskFactory shardRetentionLeaseMonitorTaskFactory;

    private ShardReplicationTask task;
    private ShardReplicateRequest shardReplicateRequest;
    private EsShardRouting shardRouting;
    private EsGetTranslogChangesResponse translogChangesResponse;

    private static final String INDEX_NAME = "test-index";
    private static final String INDEX_UUID = "test-uuid-123";
    private static final int SHARD_ID_INT = 0;
    private static final String NODE_ID = "node-1";
    private static final String LARGE_TRANSLOG_INDEX_NAME = ".replication.large_translogs";
    private static final long FROM_SEQ_NO = 100L;
    private static final long TO_SEQ_NO = 150L;

    @BeforeEach
    void setUp() {
        final Meter mockMeter = mock(Meter.class);
        when(metricRegistry.meter(anyString())).thenReturn(mockMeter);
        when(replicatorClusterInfo.getClusterId()).thenReturn("test-cluster");
        when(replicatorClusterInfo.getName()).thenReturn("test-cluster");

        final FixedTimeWaitPollConfig pollConfig = FixedTimeWaitPollConfig.builder()
                .jitterInMs(1000)
                .minSleepTimeInMs(1000)
                .build();
        when(taskConfig.getPollConfig()).thenReturn(pollConfig);
        when(taskConfig.getLargeTranslogIndexName()).thenReturn(LARGE_TRANSLOG_INDEX_NAME);
        when(taskConfig.getMaxBatchSizeInBytes()).thenReturn(32 * 1024 * 1024L); // 32 MB
        when(taskConfig.isPullBasedReplicationEnabled()).thenReturn(true);

        final TranslogBatchFragmentationConfig fragmentationConfig = TranslogBatchFragmentationConfig.builder()
                .enabled(false)
                .maxFragmentSizeInBytes(1024 * 1024L) // 1 MB
                .build();
        when(taskConfig.getTranslogBatchFragmentationConfig()).thenReturn(fragmentationConfig);

        final EsIndexMetadata indexMetadata = EsIndexMetadata.builder()
                .indexName(INDEX_NAME)
                .indexUUID(INDEX_UUID)
                .build();

        shardRouting = EsShardRouting.builder()
                .indexName(INDEX_NAME)
                .shardId(SHARD_ID_INT)
                .nodeId(NODE_ID)
                .primary(true)
                .state("STARTED")
                .active(true)
                .assignedToNode(true)
                .build();

        shardReplicateRequest = ShardReplicateRequest.builder()
                .indexMetadata(indexMetadata)
                .shardRouting(shardRouting)
                .currentNodeId(NODE_ID)
                .build();

        List<SerializedTranslog> changes = new ArrayList<>();
        for (long i = FROM_SEQ_NO; i <= TO_SEQ_NO; i++) {
            changes.add(SerializedTranslog.builder()
                    .seqNo(i)
                    .primaryTerm(1L)
                    .translogBytes("base64encodeddata")
                    .opType("INDEX")
                    .build());
        }

        translogChangesResponse = EsGetTranslogChangesResponse.builder()
                .fromSeqNo(FROM_SEQ_NO)
                .changes(changes)
                .maxSeqNoOfUpdatesOrDeletes(TO_SEQ_NO)
                .build();

        task = ShardReplicationTask.builder()
                .shardReplicateRequest(shardReplicateRequest)
                .shardsReplicationCheckpointManager(shardsReplicationCheckpointManager)
                .esClient(esClient)
                .messageQueue(messageQueue)
                .taskConfig(taskConfig)
                .sourceReplicationManager(sourceReplicationManager)
                .tasksManager(tasksManager)
                .metricsHandler(metricsHandler)
                .metricRegistry(metricRegistry)
                .replicatorClusterInfo(replicatorClusterInfo)
                .sourceEventsPublisher(sourceEventsPublisher)
                .checkpointFlushStrategy(checkpointFlushStrategy)
                .shardRetentionLeaseRenewalTaskFactory(shardRetentionLeaseRenewalTaskFactory)
                .shardRetentionLeaseMonitorTaskFactory(shardRetentionLeaseMonitorTaskFactory)
                .objectMapper(new ObjectMapper())
                .build();
    }

    @Test
    void testHandleLargeTranslogRequest_SuccessfulStorageAndPublish() throws Exception {
        final String documentId = INDEX_NAME + "_" + SHARD_ID_INT + "_" + FROM_SEQ_NO + "_" + TO_SEQ_NO;
        final StoreLargeTranslogResponse storeResponse = StoreLargeTranslogResponse.builder()
                .success(true)
                .documentId(documentId)
                .build();

        when(esClient.storeLargeTranslog(any(StoreLargeTranslogRequest.class)))
                .thenReturn(storeResponse);

        final WriteResult successWriteResult = WriteResult.builder()
                .success(true)
                .build();

        when(messageQueue.write(any(TranslogChanges.class), anyString()))
                .thenReturn(successWriteResult);

        final RecordTooLargeException exception = new RecordTooLargeException("Record too large");

        WriteResult result = invokeHandleLargeTranslogRequest(shardRouting, translogChangesResponse, exception);

        assertNotNull(result);
        assertTrue(result.isSuccess(), "Result should be successful");

        ArgumentCaptor<StoreLargeTranslogRequest> storeRequestCaptor =
                ArgumentCaptor.forClass(StoreLargeTranslogRequest.class);
        verify(esClient).storeLargeTranslog(storeRequestCaptor.capture());

        StoreLargeTranslogRequest capturedStoreRequest = storeRequestCaptor.getValue();
        assertEquals(LARGE_TRANSLOG_INDEX_NAME, capturedStoreRequest.getLargeTranslogIndexName());
        assertEquals(INDEX_NAME, capturedStoreRequest.getIndexName());
        assertEquals(SHARD_ID_INT, capturedStoreRequest.getShardId());
        assertEquals(FROM_SEQ_NO, capturedStoreRequest.getFromSeqNo());
        assertEquals(TO_SEQ_NO, capturedStoreRequest.getToSeqNo());

        ArgumentCaptor<TranslogChanges> translogChangesCaptor =
                ArgumentCaptor.forClass(TranslogChanges.class);
        ArgumentCaptor<String> shardIdCaptor = ArgumentCaptor.forClass(String.class);
        verify(messageQueue).write(translogChangesCaptor.capture(), shardIdCaptor.capture());

        TranslogChanges capturedTranslogChanges = translogChangesCaptor.getValue();
        assertEquals(SHARD_ID_INT, capturedTranslogChanges.getShardId());
        assertEquals(INDEX_NAME, capturedTranslogChanges.getIndexName());
        assertEquals(documentId, capturedTranslogChanges.getLargeTranslogMetadata().getLargeTranslogDocumentId());
        assertTrue(capturedTranslogChanges.getTranslogs().isEmpty(),
                "Translogs should be empty for large translog messages");
        assertEquals(shardReplicateRequest.getShardId(), shardIdCaptor.getValue());
    }

    @Test
    void testHandleLargeTranslogRequest_StorageFailure() throws Exception {
        final StoreLargeTranslogResponse storeResponse = StoreLargeTranslogResponse.builder()
                .success(false)
                .errorMessage("Storage failed due to cluster issues")
                .build();

        when(esClient.storeLargeTranslog(any(StoreLargeTranslogRequest.class)))
                .thenReturn(storeResponse);

        final RecordTooLargeException exception = new RecordTooLargeException("Record too large");

        WriteResult result = invokeHandleLargeTranslogRequest(shardRouting, translogChangesResponse, exception);

        assertNotNull(result);
        assertFalse(result.isSuccess(), "Result should be failure");
        assertNotNull(result.getThrowable());
        assertTrue(result.getThrowable().getMessage().contains("Failed to store large translog"));
        assertTrue(result.getThrowable().getMessage().contains("Storage failed due to cluster issues"));

        verify(messageQueue, never()).write(any(TranslogChanges.class), anyString());
    }

    @Test
    void testHandleLargeTranslogRequest_StorageThrowsException() throws Exception {
        when(esClient.storeLargeTranslog(any(StoreLargeTranslogRequest.class)))
                .thenThrow(new RuntimeException("Connection timeout"));

        final RecordTooLargeException exception = new RecordTooLargeException("Record too large");

        WriteResult result = invokeHandleLargeTranslogRequest(shardRouting, translogChangesResponse, exception);

        assertNotNull(result);
        assertFalse(result.isSuccess(), "Result should be failure");
        assertNotNull(result.getThrowable());
        assertTrue(result.getThrowable().getMessage().contains("Connection timeout"));

        verify(messageQueue, never()).write(any(TranslogChanges.class), anyString());
    }

    @Test
    void testHandleLargeTranslogRequest_MessageQueueWriteFailure() throws Exception {
        final String documentId = INDEX_NAME + "_" + SHARD_ID_INT + "_" + FROM_SEQ_NO + "_" + TO_SEQ_NO;
        final StoreLargeTranslogResponse storeResponse = StoreLargeTranslogResponse.builder()
                .success(true)
                .documentId(documentId)
                .build();

        when(esClient.storeLargeTranslog(any(StoreLargeTranslogRequest.class)))
                .thenReturn(storeResponse);

        final WriteResult failedWriteResult = WriteResult.builder()
                .success(false)
                .throwable(new RuntimeException("Kafka write failed"))
                .build();

        when(messageQueue.write(any(TranslogChanges.class), anyString()))
                .thenReturn(failedWriteResult);

        final RecordTooLargeException exception = new RecordTooLargeException("Record too large");

        WriteResult result = invokeHandleLargeTranslogRequest(shardRouting, translogChangesResponse, exception);

        assertNotNull(result);
        assertFalse(result.isSuccess(), "Result should be failure");
        assertNotNull(result.getThrowable());
        assertEquals("Kafka write failed", result.getThrowable().getMessage());

        verify(esClient).storeLargeTranslog(any(StoreLargeTranslogRequest.class));
        verify(messageQueue).write(any(TranslogChanges.class), anyString());
    }

    @Test
    void testHandleLargeTranslogRequest_MessageQueueThrowsException() throws Exception {
        final String documentId = INDEX_NAME + "_" + SHARD_ID_INT + "_" + FROM_SEQ_NO + "_" + TO_SEQ_NO;
        final StoreLargeTranslogResponse storeResponse = StoreLargeTranslogResponse.builder()
                .success(true)
                .documentId(documentId)
                .build();

        when(esClient.storeLargeTranslog(any(StoreLargeTranslogRequest.class)))
                .thenReturn(storeResponse);

        when(messageQueue.write(any(TranslogChanges.class), anyString()))
                .thenThrow(new RuntimeException("Kafka producer is closed"));

        final RecordTooLargeException exception = new RecordTooLargeException("Record too large");

        WriteResult result = invokeHandleLargeTranslogRequest(shardRouting, translogChangesResponse, exception);

        assertNotNull(result);
        assertFalse(result.isSuccess(), "Result should be failure");
        assertNotNull(result.getThrowable());
        assertTrue(result.getThrowable().getMessage().contains("Kafka producer is closed"));
    }

    @Test
    void testPoll_WhenNoNewChanges_ReturnsZeroAndUpdatesCheckpoint() throws Exception {
        when(taskConfig.getPerPollRecordsFetchSize()).thenReturn(100);
        when(esClient.getShardTranslogs(any(GetTranslogChangesRequest.class)))
                .thenReturn(EsGetTranslogChangesResponse.builder()
                        .changes(Collections.emptyList())
                        .build());

        int count = task.poll(null, null);

        assertEquals(0, count, "Should return 0 when no changes are available");
        verify(shardsReplicationCheckpointManager).updateFlushCheckpointIfNeeded(shardRouting);
        verify(messageQueue, never()).write(any(), anyString());
        verify(messageQueue, never()).writeBatch(any(), anyString());
    }

    @Test
    void testPoll_WhenSuccessWithoutFragmentation_PublishesAndSavesCheckpoint() throws Exception {
        when(taskConfig.getPerPollRecordsFetchSize()).thenReturn(100);
        when(esClient.getShardTranslogs(any(GetTranslogChangesRequest.class))).thenReturn(translogChangesResponse);
        when(messageQueue.write(any(TranslogChanges.class), anyString()))
                .thenReturn(WriteResult.builder().success(true).build());

        int count = task.poll(null, null);

        assertEquals(translogChangesResponse.getChanges().size(), count);
        verify(messageQueue).write(any(TranslogChanges.class), eq(shardReplicateRequest.getShardId()));
        verify(metricsHandler).recordTranslogPushTime(eq(INDEX_NAME), eq(SHARD_ID_INT), anyLong());
        verify(shardsReplicationCheckpointManager).saveCheckpoint(shardRouting.getEsShardId(), TO_SEQ_NO, 0L);
    }

    @Test
    void testPoll_WhenSuccessWithFragmentation_FragmentsPublishesAndSavesCheckpoint() throws Exception {
        when(taskConfig.getPerPollRecordsFetchSize()).thenReturn(100);

        final TranslogBatchFragmentationConfig enabledFragmentationConfig = TranslogBatchFragmentationConfig.builder()
                .enabled(true)
                .maxFragmentSizeInBytes(1024 * 1024L)
                .build();
        when(taskConfig.getTranslogBatchFragmentationConfig()).thenReturn(enabledFragmentationConfig);

        when(esClient.getShardTranslogs(any(GetTranslogChangesRequest.class))).thenReturn(translogChangesResponse);
        when(messageQueue.writeBatch(any(), anyString()))
                .thenReturn(WriteResult.builder().success(true).build());

        int count = task.poll(null, null);

        assertEquals(translogChangesResponse.getChanges().size(), count);
        verify(messageQueue).writeBatch(any(), eq(shardReplicateRequest.getShardId()));
        verify(metricsHandler).recordTranslogPushTime(eq(INDEX_NAME), eq(SHARD_ID_INT), anyLong());
        verify(shardsReplicationCheckpointManager).saveCheckpoint(shardRouting.getEsShardId(), TO_SEQ_NO, 0L);
    }

    @Test
    void testPoll_WhenWriteFails_ThrowsExceptionAndFiresFailureEvent() throws Exception {
        when(taskConfig.getPerPollRecordsFetchSize()).thenReturn(100);
        when(esClient.getShardTranslogs(any(GetTranslogChangesRequest.class))).thenReturn(translogChangesResponse);

        String errorMessage = "Kafka cluster down";
        when(messageQueue.write(any(TranslogChanges.class), anyString()))
                .thenReturn(WriteResult.builder()
                        .success(false)
                        .throwable(new RuntimeException(errorMessage))
                        .build());

        com.phonepe.platform.es.replicator.models.exceptions.ReplicatorError exception =
                assertThrows(com.phonepe.platform.es.replicator.models.exceptions.ReplicatorError.class,
                        () -> task.poll(null, null));

        assertInstanceOf(TranslogChangesWriteFailException.class, exception.getCause());
        assertTrue(exception.getCause().getMessage().contains("Error publishing changes to message queue"));

        verify(sourceEventsPublisher).fireShardChangesPolledEventFailure(
                eq(shardReplicateRequest.getShardId()),
                anyLong(),
                anyLong(),
                eq(translogChangesResponse.getChanges().size()),
                eq(errorMessage)
        );
        verify(shardsReplicationCheckpointManager, never()).saveCheckpoint(any(), anyLong(), anyLong());
    }

    @Test
    void testPoll_WhenEpochFencedExceptionThrown_CancelsTaskAndReturnsZero() throws IOException {
        when(taskConfig.getPerPollRecordsFetchSize()).thenReturn(100);
        when(esClient.getShardTranslogs(any(GetTranslogChangesRequest.class)))
                .thenThrow(new EpochFencedException("Epoch fenced by another worker"));

        int count = task.poll(null, null);

        assertEquals(0, count, "Should return 0 on EpochFencedException");

        verify(tasksManager).cancel(shardReplicateRequest.getShardId());
        verify(sourceEventsPublisher).fireShardChangesPolledEventFailure(
                eq(shardReplicateRequest.getShardId()),
                anyLong(),
                anyLong(),
                eq(-1),
                eq("Epoch fenced by another worker")
        );
    }

    @Test
    void testPoll_WhenCheckpointFlushStrategyMissingExceptionThrown_FiresEventAndThrows() throws IOException {
        when(taskConfig.getPerPollRecordsFetchSize()).thenReturn(100);
        when(esClient.getShardTranslogs(any(GetTranslogChangesRequest.class)))
                .thenThrow(new CheckpointFlushStrategyMissingException("Strategy missing"));

        assertThrows(RuntimeException.class, () -> task.poll(null, null));

        verify(sourceEventsPublisher).fireFlushStrategyMissingEvent(INDEX_NAME, SHARD_ID_INT);
        verify(sourceEventsPublisher).fireShardChangesPolledEventFailure(
                eq(shardReplicateRequest.getShardId()),
                anyLong(),
                anyLong(),
                eq(-1),
                eq("Strategy missing")
        );
    }

    @Test
    void testPoll_WhenGenericExceptionThrown_FiresFailureEventAndThrows() throws IOException {
        when(taskConfig.getPerPollRecordsFetchSize()).thenReturn(100);
        when(esClient.getShardTranslogs(any(GetTranslogChangesRequest.class)))
                .thenThrow(new RuntimeException("Network timeout"));

        assertThrows(RuntimeException.class, () -> task.poll(null, null));

        verify(sourceEventsPublisher).fireShardChangesPolledEventFailure(
                eq(shardReplicateRequest.getShardId()),
                anyLong(),
                anyLong(),
                eq(-1),
                eq("Network timeout")
        );
    }

    private WriteResult invokeHandleLargeTranslogRequest(
            EsShardRouting shardRouting,
            EsGetTranslogChangesResponse response,
            Throwable exception) throws Exception {

        Method method = ShardReplicationTask.class.getDeclaredMethod(
                "handleLargeTranslogRequest",
                EsShardRouting.class,
                EsGetTranslogChangesResponse.class,
                Throwable.class);
        method.setAccessible(true);
        return (WriteResult) method.invoke(task, shardRouting, response, exception);
    }
}




