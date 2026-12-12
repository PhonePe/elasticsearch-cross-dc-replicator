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

package com.phonepe.platform.es.connector.sink.processors.translog;

import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.sink.config.TranslogChangesStreamProcessorConfig;
import com.phonepe.platform.es.connector.sink.metrics.SinkMetricsHandler;
import com.phonepe.platform.es.connector.sink.security.TokenEncryptionManager;
import com.phonepe.platform.es.connector.sink.utils.SinkUtils;
import com.phonepe.platform.es.replicator.models.ErrorCode;
import com.phonepe.platform.es.replicator.models.FetchAndReplayRequest;
import com.phonepe.platform.es.replicator.models.ReplayTranslogChangesResponse;
import com.phonepe.platform.es.replicator.models.changes.LargeTranslogMetadata;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;
import org.elasticsearch.action.support.WriteRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class TranslogChangesHandlerTest {

    @Mock
    private ESClient followerEsClient;
    @Mock
    private SinkMetricsHandler sinkMetricsHandler;
    @Mock
    private TranslogChangesStreamProcessorConfig.TranslogChangesReplayConfig changesReplayConfig;
    @Mock
    private TokenEncryptionManager tokenEncryptionManager;

    private TranslogChangesHandler translogChangesHandler;
    private final String serverUrl = "http://localhost:8080";

    @BeforeEach
    void setUp() {
        translogChangesHandler = new TranslogChangesHandler(
                followerEsClient,
                sinkMetricsHandler,
                changesReplayConfig,
                tokenEncryptionManager,
                serverUrl
        );
    }

    @Test
    void testProcess_FetchAndReplay_Success() throws IOException {
        String docId = "test-index_0_1_100";
        String indexName = "test-index";
        String encryptedToken = "encrypted_token_value";

        TranslogChanges changes = new TranslogChanges();
        changes.setIndexName(indexName);
        changes.setShardId(0);
        changes.setLargeTranslogMetadata(LargeTranslogMetadata.builder()
                .largeTranslogDocumentId(docId)
                .translogSizeInBytes(1024L)
                .build());

        ReplayTranslogChangesResponse successResponse = new ReplayTranslogChangesResponse();
        successResponse.setSuccess(true);
        successResponse.setSequence(100L);

        when(tokenEncryptionManager.encrypt(docId)).thenReturn(encryptedToken);
        when(changesReplayConfig.getRefreshPolicy()).thenReturn(WriteRequest.RefreshPolicy.NONE);
        when(followerEsClient.fetchAndReplayTranslogs(any(FetchAndReplayRequest.class), eq(encryptedToken)))
                .thenReturn(successResponse);

        TranslogChangeProcessResult result = translogChangesHandler.process(changes);

        assertTrue(result.isSuccess());
        assertEquals(100L, result.getLastSuccessfulSequence());

        ArgumentCaptor<FetchAndReplayRequest> requestCaptor = ArgumentCaptor.forClass(FetchAndReplayRequest.class);
        verify(followerEsClient).fetchAndReplayTranslogs(requestCaptor.capture(), eq(encryptedToken));

        FetchAndReplayRequest capturedRequest = requestCaptor.getValue();
        assertEquals(docId, capturedRequest.getLargeTranslogDocumentId());
        assertEquals(serverUrl + SinkUtils.REPLICATION_SINK_LARGE_TRANSLOG_ENDPOINT + "/" + docId, capturedRequest.getCallbackUrl());
    }

    @Test
    void testProcess_FetchAndReplay_FailureResponse() throws IOException {
        String docId = "test-index_0_1_50";
        TranslogChanges changes = new TranslogChanges();
        changes.setIndexName("test-index");
        changes.setShardId(0);
        changes.setLargeTranslogMetadata(LargeTranslogMetadata.builder()
                .largeTranslogDocumentId(docId)
                .translogSizeInBytes(512L)
                .build());

        ReplayTranslogChangesResponse failedResponse = new ReplayTranslogChangesResponse();
        failedResponse.setSuccess(false);
        failedResponse.setErrorMessage("Internal Server Error");
        failedResponse.setErrorCode(ErrorCode.TRANSLOG_FETCH_FAILED);

        when(tokenEncryptionManager.encrypt(docId)).thenReturn("token");
        when(followerEsClient.fetchAndReplayTranslogs(any(), anyString())).thenReturn(failedResponse);

        TranslogChangeProcessResult result = translogChangesHandler.process(changes);

        assertFalse(result.isSuccess());
        assertEquals(ErrorCode.TRANSLOG_FETCH_FAILED, result.getErrorCode());
        assertEquals("Internal Server Error", result.getErrorMessage());
    }

    @Test
    void testProcess_FetchAndReplay_NetworkTimeout_ThrowsException() throws IOException {
        String docId = "test-index_0_1_30";
        TranslogChanges changes = new TranslogChanges();
        changes.setIndexName("test-index");
        changes.setShardId(0);
        changes.setLargeTranslogMetadata(LargeTranslogMetadata.builder()
                .largeTranslogDocumentId(docId)
                .translogSizeInBytes(256L)
                .build());

        when(tokenEncryptionManager.encrypt(docId)).thenReturn("token");
        when(followerEsClient.fetchAndReplayTranslogs(any(), anyString()))
                .thenThrow(new IOException("Network Timeout"));

        IOException exception = assertThrows(IOException.class, () -> {
            translogChangesHandler.process(changes);
        });

        assertEquals("Network Timeout", exception.getMessage());
    }
}