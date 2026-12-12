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

package com.phonepe.platform.es.connector.sink.managers.impl;

import com.phonepe.plaftorm.es.replicator.commons.cluster.ReplicationClusterController;
import com.phonepe.plaftorm.es.replicator.commons.job.JobExecutor;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.sink.HousekeepingService;
import com.phonepe.platform.es.connector.sink.SinkConnectorConfig;
import com.phonepe.platform.es.connector.sink.exceptions.InvalidTokenException;
import com.phonepe.platform.es.connector.sink.security.TokenEncryptionManager;
import com.phonepe.platform.es.connector.sink.tasks.MetadataHandlerTask;
import com.phonepe.platform.es.connector.sink.tasks.ReplicationTask;
import com.phonepe.platform.es.replicator.models.EsGetTranslogChangesResponse;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class SinkReplicationManagerImplTest {

    @Mock
    private JobExecutor<Void> jobExecutor;
    @Mock
    private ReplicationTask replicationTask;
    @Mock
    private MetadataHandlerTask metadataHandlerTask;
    @Mock
    private ReplicationClusterController replicationClusterController;
    @Mock
    private ESClient esClient;
    @Mock
    private HousekeepingService housekeepingService;
    @Mock
    private TokenEncryptionManager tokenEncryptionManager;
    @Mock
    private ESClient sourceEsClient;
    @Mock
    private SinkConnectorConfig sinkConnectorConfig;

    private SinkReplicationManagerImpl sinkReplicationManager;

    @BeforeEach
    void setUp() {
        sinkReplicationManager = new SinkReplicationManagerImpl(
                jobExecutor,
                replicationTask,
                metadataHandlerTask,
                replicationClusterController,
                esClient,
                housekeepingService,
                tokenEncryptionManager,
                sourceEsClient,
                sinkConnectorConfig
        );
    }

    @Test
    void testGetLargeTranslogFromDocument_Success() throws IOException {
        String docId = "doc_12345";
        String token = "valid_encrypted_token";
        String indexName = "large_translog_index";

        EsGetTranslogChangesResponse expectedResponse = new EsGetTranslogChangesResponse();

        doNothing().when(tokenEncryptionManager).validateToken(token, docId);
        when(sinkConnectorConfig.getLargeTranslogIndexName()).thenReturn(indexName);
        when(sourceEsClient.getTranslogFromDocument(indexName, docId)).thenReturn(expectedResponse);

        EsGetTranslogChangesResponse actualResponse = sinkReplicationManager.getLargeTranslogFromDocument(docId, token);

        assertNotNull(actualResponse);
        assertEquals(expectedResponse, actualResponse);
        verify(tokenEncryptionManager).validateToken(token, docId);
        verify(sourceEsClient).getTranslogFromDocument(indexName, docId);
    }

    @Test
    void testGetLargeTranslogFromDocument_MissingDocumentId() {
        String token = "any_token";

        IllegalArgumentException exception = assertThrows(IllegalArgumentException.class, () ->
            sinkReplicationManager.getLargeTranslogFromDocument(null, token)
        );

        assertTrue(exception.getMessage().contains("Missing required field"));
        verifyNoInteractions(tokenEncryptionManager);
        verifyNoInteractions(sourceEsClient);
    }

    @Test
    void testGetLargeTranslogFromDocument_InvalidToken() {
        String docId = "doc_12345";
        String token = "invalid_token";

        String errMsg = "Invalid or expired token provided for fetching large translog document";
        doThrow(new InvalidTokenException(errMsg)).when(tokenEncryptionManager).validateToken(token, docId);

        InvalidTokenException exception = assertThrows(InvalidTokenException.class, () ->
            sinkReplicationManager.getLargeTranslogFromDocument(docId, token)
        );

        assertEquals(errMsg, exception.getMessage());
        verify(tokenEncryptionManager).validateToken(token, docId);
        verifyNoInteractions(sourceEsClient);
    }

    @Test
    void testGetLargeTranslogFromDocument_ClientThrowsIOException() throws IOException {
        String docId = "doc_12345";
        String token = "valid_token";
        String indexName = "large_translog_index";


        doNothing().when(tokenEncryptionManager).validateToken(token, docId);
        when(sinkConnectorConfig.getLargeTranslogIndexName()).thenReturn(indexName);
        when(sourceEsClient.getTranslogFromDocument(anyString(), anyString()))
            .thenThrow(new IOException("Elasticsearch unavailable"));

        IOException exception = assertThrows(IOException.class, () ->
            sinkReplicationManager.getLargeTranslogFromDocument(docId, token)
        );

        assertEquals("Elasticsearch unavailable", exception.getMessage());
        verify(sourceEsClient).getTranslogFromDocument(indexName, docId);
    }
}