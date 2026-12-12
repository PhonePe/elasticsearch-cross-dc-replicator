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

package com.phonepe.platform.es.connector.source.managers;

import com.phonepe.plaftorm.es.replicator.commons.queue.MessageQueue;
import com.phonepe.plaftorm.es.replicator.commons.queue.WriteResult;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.source.exceptions.TranslogChangesWriteFailException;
import com.phonepe.platform.es.replicator.models.EsGetTranslogChangesResponse;
import com.phonepe.platform.es.replicator.models.GetTranslogChangesRequest;
import com.phonepe.platform.es.replicator.models.SerializedTranslog;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ChangesHelperTest {

    @Mock private ESClient esClient;
    @Mock private MessageQueue<TranslogChanges> messageQueue;

    private ChangesHelper changesHelper;

    private static final String INDEX_NAME = "test-index";
    private static final int SHARD_ID = 2;

    @BeforeEach
    void setUp() {
        changesHelper = new ChangesHelper(esClient, messageQueue);
    }

    @Test
    void testReplayChanges_success_returnsWriteResult() throws Exception {
        SerializedTranslog translog = SerializedTranslog.builder()
                .translogBytes("bytes").seqNo(1).primaryTerm(1).opType("INDEX").build();
        EsGetTranslogChangesResponse response = buildResponse(List.of(translog));
        WriteResult expected = WriteResult.builder().success(true).build();

        when(esClient.getShardTranslogs(any())).thenReturn(response);
        when(messageQueue.write(any(), anyString())).thenReturn(expected);

        WriteResult result = changesHelper.replayChanges(buildRequest());

        assertSame(expected, result);
        assertTrue(result.isSuccess());
    }

    @Test
    void testReplayChanges_buildsTranslogChangesFromResponse() throws Exception {
        SerializedTranslog translog = SerializedTranslog.builder()
                .translogBytes("data").seqNo(5).primaryTerm(1).opType("DELETE").build();
        EsGetTranslogChangesResponse response = buildResponse(List.of(translog));

        when(esClient.getShardTranslogs(any())).thenReturn(response);
        when(messageQueue.write(any(), anyString())).thenReturn(WriteResult.builder().success(true).build());

        changesHelper.replayChanges(buildRequest());

        ArgumentCaptor<TranslogChanges> changesCaptor = ArgumentCaptor.forClass(TranslogChanges.class);
        verify(messageQueue).write(changesCaptor.capture(), anyString());

        TranslogChanges captured = changesCaptor.getValue();
        assertEquals(INDEX_NAME, captured.getIndexName());
        assertEquals(SHARD_ID, captured.getShardId());
        assertEquals(10L, captured.getMaxSeqNoOfUpdatesOrDeletes());
        assertEquals(1, captured.getTranslogs().size());
        assertEquals("data", captured.getTranslogs().get(0).getTranslogBytes());
    }

    @Test
    void testReplayChanges_usesCorrectTrackingContext() throws Exception {
        EsGetTranslogChangesResponse response = buildResponse(List.of(
                SerializedTranslog.builder().translogBytes("b").seqNo(0).primaryTerm(1).opType("INDEX").build()));

        when(esClient.getShardTranslogs(any())).thenReturn(response);
        when(messageQueue.write(any(), anyString())).thenReturn(WriteResult.builder().success(true).build());

        changesHelper.replayChanges(buildRequest());

        ArgumentCaptor<String> trackingCaptor = ArgumentCaptor.forClass(String.class);
        verify(messageQueue).write(any(), trackingCaptor.capture());

        assertEquals(INDEX_NAME + SHARD_ID, trackingCaptor.getValue());
    }

    @Test
    void testReplayChanges_setsConnectorSentTimestamp() throws Exception {
        EsGetTranslogChangesResponse response = buildResponse(List.of(
                SerializedTranslog.builder().translogBytes("b").seqNo(0).primaryTerm(1).opType("INDEX").build()));

        when(esClient.getShardTranslogs(any())).thenReturn(response);
        when(messageQueue.write(any(), anyString())).thenReturn(WriteResult.builder().success(true).build());

        long before = System.currentTimeMillis();
        changesHelper.replayChanges(buildRequest());
        long after = System.currentTimeMillis();

        ArgumentCaptor<TranslogChanges> captor = ArgumentCaptor.forClass(TranslogChanges.class);
        verify(messageQueue).write(captor.capture(), anyString());

        long ts = captor.getValue().getConnectorSentTimestamp();
        assertTrue(ts >= before && ts <= after, "connectorSentTimestamp should be set to current time");
    }

    @Test
    void testReplayChanges_emptyTranslogs_writesEmptyList() throws Exception {
        EsGetTranslogChangesResponse response = buildResponse(List.of());

        when(esClient.getShardTranslogs(any())).thenReturn(response);
        when(messageQueue.write(any(), anyString())).thenReturn(WriteResult.builder().success(true).build());

        changesHelper.replayChanges(buildRequest());

        ArgumentCaptor<TranslogChanges> captor = ArgumentCaptor.forClass(TranslogChanges.class);
        verify(messageQueue).write(captor.capture(), anyString());
        assertTrue(captor.getValue().getTranslogs().isEmpty());
    }

    @Test
    void testReplayChanges_esClientThrowsIOException_wrapsInTranslogChangesWriteFailException() throws Exception {
        when(esClient.getShardTranslogs(any())).thenThrow(new IOException("ES unreachable"));

        TranslogChangesWriteFailException ex = assertThrows(
                TranslogChangesWriteFailException.class,
                () -> changesHelper.replayChanges(buildRequest()));

        assertNotNull(ex.getCause());
        assertTrue(ex.getCause() instanceof IOException);
        assertEquals("ES unreachable", ex.getCause().getMessage());
    }

    @Test
    void testReplayChanges_messageQueueThrows_wrapsInTranslogChangesWriteFailException() throws Exception {
        EsGetTranslogChangesResponse response = buildResponse(List.of(
                SerializedTranslog.builder().translogBytes("b").seqNo(0).primaryTerm(1).opType("INDEX").build()));

        when(esClient.getShardTranslogs(any())).thenReturn(response);
        when(messageQueue.write(any(), anyString())).thenThrow(new RuntimeException("queue full"));

        TranslogChangesWriteFailException ex = assertThrows(
                TranslogChangesWriteFailException.class,
                () -> changesHelper.replayChanges(buildRequest()));

        assertNotNull(ex.getCause());
        assertEquals("queue full", ex.getCause().getMessage());
    }

    @Test
    void testReplayChanges_exceptionMessage_containsContext() throws Exception {
        when(esClient.getShardTranslogs(any())).thenThrow(new IOException("network error"));

        TranslogChangesWriteFailException ex = assertThrows(
                TranslogChangesWriteFailException.class,
                () -> changesHelper.replayChanges(buildRequest()));

        assertTrue(ex.getMessage().contains("Failed to replay translog changes"));
    }

    private GetTranslogChangesRequest buildRequest() {
        return GetTranslogChangesRequest.builder()
                .indexName(INDEX_NAME)
                .shardId(SHARD_ID)
                .fromSeqNo(0L)
                .build();
    }

    private EsGetTranslogChangesResponse buildResponse(List<SerializedTranslog> translogs) {
        return EsGetTranslogChangesResponse.builder()
                .changes(translogs)
                .maxSeqNoOfUpdatesOrDeletes(10L)
                .lastSyncedGlobalCheckpoint(9L)
                .build();
    }
}

