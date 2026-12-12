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

package com.phonepe.platform.es.client;

import com.codahale.metrics.Histogram;
import com.codahale.metrics.Meter;
import com.codahale.metrics.MetricRegistry;
import com.phonepe.platform.es.replicator.models.EsGetTranslogChangesResponse;
import com.phonepe.platform.es.replicator.models.GetTranslogChangesRequest;
import com.phonepe.platform.es.replicator.models.StoreLargeTranslogRequest;
import com.phonepe.platform.es.replicator.models.StoreLargeTranslogResponse;
import com.phonepe.platform.es.replicator.models.changes.AliasAddRequest;
import com.phonepe.platform.es.replicator.models.changes.AliasChanges;
import com.phonepe.platform.es.replicator.models.changes.AliasRemoveRequest;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewLatestShardRetentionLeaseSequenceResult;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewRetentionLeaseRequest;
import com.phonepe.platform.es.replicator.models.leases.ESRetentionLease;
import org.apache.http.HttpEntity;
import org.apache.http.StatusLine;
import org.apache.http.message.BasicHeader;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestClientBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ESRestClientImplTest {

    @Mock
    private RestClientBuilder restClientBuilder;

    @Mock
    private RestClient restClient;

    @Mock
    private MetricRegistry metricRegistry;

    @Mock
    private ReplicatorClusterInfo replicatorClusterInfo;

    @Mock
    private Response response;

    @Mock
    private HttpEntity httpEntity;

    @Mock
    private StatusLine statusLine;

    @Mock
    private Meter meter;

    @Mock
    private Histogram histogram;

    private ESRestClientImpl esRestClient;

    @BeforeEach
    void setUp() throws IOException {
        when(restClientBuilder.build()).thenReturn(restClient);
        lenient().when(replicatorClusterInfo.getName()).thenReturn("test-cluster");
        lenient().when(metricRegistry.meter(any())).thenReturn(meter);
        lenient().when(metricRegistry.histogram(any())).thenReturn(histogram);
        lenient().when(response.getEntity()).thenReturn(httpEntity);
        lenient().when(restClient.performRequest(any(Request.class))).thenReturn(response);
        lenient().when(response.getStatusLine()).thenReturn(statusLine);

        esRestClient = new ESRestClientImpl(restClientBuilder, metricRegistry, replicatorClusterInfo);
    }

    @Test
    void testGetShardTranslogs_Success() throws IOException {
        // Arrange
        final GetTranslogChangesRequest request = new GetTranslogChangesRequest();
        request.setIndexName("test-index");
        request.setIndexUUID("test-uuid");
        request.setShardId(0);
        request.setFromSeqNo(0L);
        request.setMaxBatchSizeInBytes(32 * 1024 * 1024);
        request.setToSeqNo(2000L);
        request.setPreferTranslog(true);

        final String responseJson = "{\"changes\":[],\"fromSeqNo\":0,\"lastSyncedGlobalCheckpoint\":100,\"maxSeqNoOfUpdatesOrDeletes\":100,\"documentIds\":[]}";
        final InputStream inputStream = new ByteArrayInputStream(responseJson.getBytes());

        when(metricRegistry.histogram(anyString())).thenReturn(histogram);
        when(metricRegistry.meter(anyString())).thenReturn(meter);
        when(restClient.performRequest(any(Request.class))).thenReturn(response);
        when(response.getEntity()).thenReturn(httpEntity);
        when(httpEntity.getContent()).thenReturn(inputStream);

        // Act
        final EsGetTranslogChangesResponse result = esRestClient.getShardTranslogs(request);

        // Assert
        assertNotNull(result);
        verify(restClient).performRequest(any(Request.class));
    }

    @Test
    void testGetShardTranslogs_ThrowsIOException() throws IOException {
        // Arrange
        final GetTranslogChangesRequest request = new GetTranslogChangesRequest();
        request.setIndexName("test-index");
        request.setIndexUUID("test-uuid");
        request.setShardId(0);
        request.setFromSeqNo(0L);
        request.setMaxBatchSizeInBytes(32 * 1024 * 1024);
        request.setToSeqNo(2000L);

        when(restClient.performRequest(any(Request.class))).thenThrow(new IOException("Connection failed"));

        // Act & Assert
        assertThrows(IOException.class, () -> esRestClient.getShardTranslogs(request));
    }

    @Test
    void testAddOrRenewRetentionLease_Success() throws IOException {
        // Arrange
        final AddOrRenewRetentionLeaseRequest request = AddOrRenewRetentionLeaseRequest.builder()
                .clusterId("test-cluster")
                .indexName("test-index")
                .indexUUID("test-uuid")
                .shardId(0)
                .retainingSequenceNumber(100L)
                .build();

        when(restClient.performRequest(any(Request.class))).thenReturn(response);

        // Act
        esRestClient.addOrRenewRetentionLease(request);

        // Assert
        verify(restClient).performRequest(any(Request.class));
    }

    @Test
    void testAddOrRenewRetentionLease_ThrowsIOException() throws IOException {
        // Arrange
        final AddOrRenewRetentionLeaseRequest request = AddOrRenewRetentionLeaseRequest.builder()
                .clusterId("test-cluster")
                .indexName("test-index")
                .indexUUID("test-uuid")
                .shardId(0)
                .retainingSequenceNumber(100L)
                .build();

        when(restClient.performRequest(any(Request.class))).thenThrow(new IOException("Network error"));

        // Act & Assert
        assertThrows(IOException.class, () -> esRestClient.addOrRenewRetentionLease(request));
    }

    @Test
    void testRetainLatestCheckpoints_Success() throws IOException {
        // Arrange
        final String responseJson = "{\"result\":[]}";
        final InputStream inputStream = new ByteArrayInputStream(responseJson.getBytes());

        when(restClient.performRequest(any(Request.class))).thenReturn(response);
        when(response.getEntity()).thenReturn(httpEntity);
        when(httpEntity.getContent()).thenReturn(inputStream);
        when(httpEntity.getContentType()).thenReturn(new BasicHeader("Content-Type", "application/json; charset=UTF-8"));

        // Act
        final AddOrRenewLatestShardRetentionLeaseSequenceResult result =
                esRestClient.retainLatestCheckpoints("test-cluster", "index1", "index2");

        // Assert
        assertNotNull(result);
        verify(restClient).performRequest(any(Request.class));
    }

    @Test
    void testRetainLatestCheckpoints_WithNoIndices() throws IOException {
        // Arrange
        final String responseJson = "{\"result\":[]}";
        final InputStream inputStream = new ByteArrayInputStream(responseJson.getBytes());

        when(restClient.performRequest(any(Request.class))).thenReturn(response);
        when(response.getEntity()).thenReturn(httpEntity);
        when(httpEntity.getContent()).thenReturn(inputStream);
        when(httpEntity.getContentType()).thenReturn(new BasicHeader("Content-Type", "application/json; charset=UTF-8"));

        // Act
        final AddOrRenewLatestShardRetentionLeaseSequenceResult result =
                esRestClient.retainLatestCheckpoints("test-cluster");

        // Assert
        assertNotNull(result);
        verify(restClient).performRequest(any(Request.class));
    }

    @Test
    void testRetainLatestCheckpoints_ThrowsIOException() throws IOException {
        // Arrange
        when(restClient.performRequest(any(Request.class))).thenThrow(new IOException("Request failed"));

        // Act & Assert
        assertThrows(IOException.class,
                () -> esRestClient.retainLatestCheckpoints("test-cluster", "index1"));
    }

    @Test
    void testGetShardRetentionLease_Success() throws IOException {
        // Arrange
        final String responseJson = "{\"indices\":{\"test-index\":{\"shards\":{\"0\":[" +
                "{\"routing\":{\"primary\":true},\"seq_no\":{\"local_checkpoint\":100}," +
                "\"retention_leases\":{\"leases\":[{\"id\":\"esr-lease\",\"source\":\"esr\"," +
                "\"retaining_seq_no\":95,\"timestamp\":1700000000000}]}}]}}}}";
        final InputStream inputStream = new ByteArrayInputStream(responseJson.getBytes());

        when(restClient.performRequest(any(Request.class))).thenReturn(response);
        when(response.getEntity()).thenReturn(httpEntity);
        when(httpEntity.getContent()).thenReturn(inputStream);

        // Act
        final Optional<ESRetentionLease> result = esRestClient.getShardRetentionLease("test-index", 0);

        // Assert
        assertTrue(result.isPresent());
        assertEquals("esr-lease", result.get().getLeaseId());
        assertEquals("esr", result.get().getSource());
        assertEquals(95L, result.get().getRetainingSeqNo());
        assertEquals(100L, result.get().getLocalCheckpoint());
        verify(restClient).performRequest(any(Request.class));
    }

    @Test
    void testGetShardRetentionLease_NoESRLease() throws IOException {
        // Arrange
        final String responseJson = "{\"indices\":{\"test-index\":{\"shards\":{\"0\":[" +
                "{\"routing\":{\"primary\":true},\"seq_no\":{\"local_checkpoint\":100}," +
                "\"retention_leases\":{\"leases\":[{\"id\":\"peer/xyz\",\"source\":\"peer_recovery\"," +
                "\"retaining_seq_no\":95,\"timestamp\":1700000000000}]}}]}}}}";
        final InputStream inputStream = new ByteArrayInputStream(responseJson.getBytes());

        when(restClient.performRequest(any(Request.class))).thenReturn(response);
        when(response.getEntity()).thenReturn(httpEntity);
        when(httpEntity.getContent()).thenReturn(inputStream);

        // Act
        final Optional<ESRetentionLease> result = esRestClient.getShardRetentionLease("test-index", 0);

        // Assert
        assertFalse(result.isPresent());
        verify(restClient).performRequest(any(Request.class));
    }

    @Test
    void testGetShardRetentionLease_EmptyResponse() throws IOException {
        // Arrange
        final String responseJson = "{}";
        final InputStream inputStream = new ByteArrayInputStream(responseJson.getBytes());

        when(restClient.performRequest(any(Request.class))).thenReturn(response);
        when(response.getEntity()).thenReturn(httpEntity);
        when(httpEntity.getContent()).thenReturn(inputStream);

        // Act
        final Optional<ESRetentionLease> result = esRestClient.getShardRetentionLease("test-index", 0);

        // Assert
        assertFalse(result.isPresent());
        verify(restClient).performRequest(any(Request.class));
    }

    @Test
    void testGetShardRetentionLease_ThrowsIOException() throws IOException {
        // Arrange
        when(restClient.performRequest(any(Request.class))).thenThrow(new IOException("Connection error"));

        // Act & Assert
        assertThrows(IOException.class,
                () -> esRestClient.getShardRetentionLease("test-index", 0));
    }

    @Test
    void testGetShardRetentionLease_WithMultipleShards() throws IOException {
        // Arrange
        final String responseJson = "{\"indices\":{\"test-index\":{\"shards\":{\"1\":[" +
                "{\"routing\":{\"primary\":true},\"seq_no\":{\"local_checkpoint\":500}," +
                "\"retention_leases\":{\"leases\":[{\"id\":\"esr-shard1\",\"source\":\"esr\"," +
                "\"retaining_seq_no\":495,\"timestamp\":1700000001000}]}}]}}}}";
        final InputStream inputStream = new ByteArrayInputStream(responseJson.getBytes());

        when(restClient.performRequest(any(Request.class))).thenReturn(response);
        when(response.getEntity()).thenReturn(httpEntity);
        when(httpEntity.getContent()).thenReturn(inputStream);

        // Act
        final Optional<ESRetentionLease> result = esRestClient.getShardRetentionLease("test-index", 1);

        // Assert
        assertTrue(result.isPresent());
        assertEquals("esr-shard1", result.get().getLeaseId());
        assertEquals(500L, result.get().getLocalCheckpoint());
        verify(restClient).performRequest(any(Request.class));
    }

    @Test
    void testGetShardRetentionLease_WithNegativeCheckpoint() throws IOException {
        // Arrange - Uninitialized shard with -1 checkpoint
        final String responseJson = "{\"indices\":{\"test-index\":{\"shards\":{\"0\":[" +
                "{\"routing\":{\"primary\":true},\"seq_no\":{\"local_checkpoint\":-1}," +
                "\"retention_leases\":{\"leases\":[{\"id\":\"esr-lease\",\"source\":\"esr\"," +
                "\"retaining_seq_no\":0,\"timestamp\":1700000000000}]}}]}}}}";
        final InputStream inputStream = new ByteArrayInputStream(responseJson.getBytes());

        when(restClient.performRequest(any(Request.class))).thenReturn(response);
        when(response.getEntity()).thenReturn(httpEntity);
        when(httpEntity.getContent()).thenReturn(inputStream);

        // Act
        final Optional<ESRetentionLease> result = esRestClient.getShardRetentionLease("test-index", 0);

        // Assert
        assertTrue(result.isPresent());
        assertEquals(-1L, result.get().getLocalCheckpoint());
        verify(restClient).performRequest(any(Request.class));
    }

    @Test
    void testGetShardRetentionLease_WithSpecialCharactersInLeaseId() throws IOException {
        // Arrange
        final String responseJson = "{\"indices\":{\"test-index\":{\"shards\":{\"0\":[" +
                "{\"routing\":{\"primary\":true},\"seq_no\":{\"local_checkpoint\":100}," +
                "\"retention_leases\":{\"leases\":[{\"id\":\"esr:test-index[0]@node-123\"," +
                "\"source\":\"esr\",\"retaining_seq_no\":95,\"timestamp\":1700000000000}]}}]}}}}";
        final InputStream inputStream = new ByteArrayInputStream(responseJson.getBytes());

        when(restClient.performRequest(any(Request.class))).thenReturn(response);
        when(response.getEntity()).thenReturn(httpEntity);
        when(httpEntity.getContent()).thenReturn(inputStream);

        // Act
        final Optional<ESRetentionLease> result = esRestClient.getShardRetentionLease("test-index", 0);

        // Assert
        assertTrue(result.isPresent());
        assertEquals("esr:test-index[0]@node-123", result.get().getLeaseId());
        verify(restClient).performRequest(any(Request.class));
    }

    @Test
    void testUpdateAlias_Success() throws IOException {
        // Arrange
        final List<AliasChanges> aliasChanges = new ArrayList<>();
        final AliasChanges addAliasChange = AliasChanges.builder()
                .add(AliasAddRequest.builder()
                        .index("test-index")
                        .alias("test-alias")
                        .build())
                .build();
        aliasChanges.add(addAliasChange);

        when(metricRegistry.histogram(anyString())).thenReturn(histogram);
        when(metricRegistry.meter(anyString())).thenReturn(meter);
        when(restClient.performRequest(any(Request.class))).thenReturn(response);
        when(response.getStatusLine()).thenReturn(statusLine);
        when(statusLine.getStatusCode()).thenReturn(200);

        // Act
        final StatusLine result = esRestClient.updateAlias("test-index", aliasChanges);

        // Assert
        assertNotNull(result);
        assertEquals(200, result.getStatusCode());
        verify(restClient).performRequest(any(Request.class));
    }

    @Test
    void testUpdateAlias_MultipleActions() throws IOException {
        // Arrange
        final List<AliasChanges> aliasChanges = new ArrayList<>();

        final AliasChanges addAliasChange = AliasChanges.builder()
                .add(AliasAddRequest.builder()
                        .index("test-index")
                        .alias("alias1")
                        .build())
                .build();
        aliasChanges.add(addAliasChange);

        final AliasChanges removeAliasChange = AliasChanges.builder()
                .remove(AliasRemoveRequest.builder()
                        .index("test-index")
                        .alias("alias2")
                        .build())
                .build();
        aliasChanges.add(removeAliasChange);

        when(metricRegistry.histogram(anyString())).thenReturn(histogram);
        when(metricRegistry.meter(anyString())).thenReturn(meter);
        when(restClient.performRequest(any(Request.class))).thenReturn(response);
        when(response.getStatusLine()).thenReturn(statusLine);

        // Act
        final StatusLine result = esRestClient.updateAlias("test-index", aliasChanges);

        // Assert
        assertNotNull(result);
        verify(restClient).performRequest(any(Request.class));
    }

    @Test
    void testUpdateAlias_ThrowsIOException() throws IOException {
        // Arrange
        final List<AliasChanges> aliasChanges = Collections.emptyList();
        when(restClient.performRequest(any(Request.class))).thenThrow(new IOException("Alias update failed"));

        // Act & Assert
        assertThrows(IOException.class, () -> esRestClient.updateAlias("test-index", aliasChanges));
    }

    @Test
    void testConstructor_InitializesCorrectly() {
        // Assert
        assertNotNull(esRestClient);
    }

    @Test
    void testGetShardRetentionLease_WithLargeSequenceNumbers() throws IOException {
        // Arrange
        final long largeSeqNo = Long.MAX_VALUE - 1;
        final String responseJson = String.format(
                "{\"indices\":{\"test-index\":{\"shards\":{\"0\":[" +
                "{\"routing\":{\"primary\":true},\"seq_no\":{\"local_checkpoint\":%d}," +
                "\"retention_leases\":{\"leases\":[{\"id\":\"esr-lease\",\"source\":\"esr\"," +
                "\"retaining_seq_no\":%d,\"timestamp\":1700000000000}]}}]}}}}",
                Long.MAX_VALUE, largeSeqNo);
        final InputStream inputStream = new ByteArrayInputStream(responseJson.getBytes());

        when(restClient.performRequest(any(Request.class))).thenReturn(response);
        when(response.getEntity()).thenReturn(httpEntity);
        when(httpEntity.getContent()).thenReturn(inputStream);

        // Act
        final Optional<ESRetentionLease> result = esRestClient.getShardRetentionLease("test-index", 0);

        // Assert
        assertTrue(result.isPresent());
        assertEquals(Long.MAX_VALUE, result.get().getLocalCheckpoint());
        assertEquals(largeSeqNo, result.get().getRetainingSeqNo());
    }

    @Test
    void testGetShardRetentionLease_WithZeroValues() throws IOException {
        // Arrange
        final String responseJson = "{\"indices\":{\"test-index\":{\"shards\":{\"0\":[" +
                "{\"routing\":{\"primary\":true},\"seq_no\":{\"local_checkpoint\":0}," +
                "\"retention_leases\":{\"leases\":[{\"id\":\"esr-lease\",\"source\":\"esr\"," +
                "\"retaining_seq_no\":0,\"timestamp\":0}]}}]}}}}";
        final InputStream inputStream = new ByteArrayInputStream(responseJson.getBytes());

        when(restClient.performRequest(any(Request.class))).thenReturn(response);
        when(response.getEntity()).thenReturn(httpEntity);
        when(httpEntity.getContent()).thenReturn(inputStream);

        // Act
        final Optional<ESRetentionLease> result = esRestClient.getShardRetentionLease("test-index", 0);

        // Assert
        assertTrue(result.isPresent());
        assertEquals(0L, result.get().getLocalCheckpoint());
        assertEquals(0L, result.get().getRetainingSeqNo());
        assertEquals(0L, result.get().getTimestamp());
    }

    @Test
    void testStoreLargeTranslog_Success() throws IOException {
        StoreLargeTranslogRequest request = new StoreLargeTranslogRequest();

        String responseJson = "{" +
                "\"success\": true," +
                "\"documentId\": \"doc-123\"" +
                "}";

        InputStream inputStream = new ByteArrayInputStream(responseJson.getBytes());

        when(restClient.performRequest(any(Request.class))).thenReturn(response);
        when(response.getEntity()).thenReturn(httpEntity);
        when(httpEntity.getContent()).thenReturn(inputStream);

        StoreLargeTranslogResponse result = esRestClient.storeLargeTranslog(request);

        assertNotNull(result);
        assertTrue(result.isSuccess());
        assertEquals("doc-123", result.getDocumentId());

        verify(restClient).performRequest(any(Request.class));

        verify(metricRegistry).meter(anyString());
        verify(meter).mark();
        verify(metricRegistry).histogram(anyString());
        verify(histogram).update(any(Long.class));
    }

    @Test
    void testStoreLargeTranslog_ThrowsIOException() throws IOException {
        StoreLargeTranslogRequest request = new StoreLargeTranslogRequest();
        when(restClient.performRequest(any(Request.class))).thenThrow(new IOException("Storage failed"));

        assertThrows(IOException.class, () -> esRestClient.storeLargeTranslog(request));
    }

    @Test
    void testGetTranslogFromDocument_Success() throws IOException {
        String indexName = "test-index";
        String docId = "doc-123";

        String json = "{" +
                "\"_source\": {" +
                "\"translogResponse\": {" +
                "\"changes\": []," +
                "\"fromSeqNo\": 10," +
                "\"lastSyncedGlobalCheckpoint\": 20" +
                "}" +
                "}" +
                "}";

        InputStream inputStream = new ByteArrayInputStream(json.getBytes());

        when(metricRegistry.histogram(anyString())).thenReturn(histogram);
        when(metricRegistry.meter(anyString())).thenReturn(meter);
        when(restClient.performRequest(any(Request.class))).thenReturn(response);
        when(response.getStatusLine()).thenReturn(statusLine);
        when(statusLine.getStatusCode()).thenReturn(200);
        when(response.getEntity()).thenReturn(httpEntity);
        when(httpEntity.getContent()).thenReturn(inputStream);

        EsGetTranslogChangesResponse result = esRestClient.getTranslogFromDocument(indexName, docId);

        assertNotNull(result);
        assertEquals(10L, result.getFromSeqNo());
    }

    @Test
    void testGetTranslogFromDocument_Failure_Non200() throws IOException {
        when(restClient.performRequest(any(Request.class))).thenReturn(response);
        when(response.getStatusLine()).thenReturn(statusLine);
        when(statusLine.getStatusCode()).thenReturn(404);

        IOException ex = assertThrows(IOException.class,
                () -> esRestClient.getTranslogFromDocument("idx", "doc"));
        assertTrue(ex.getMessage().contains("status: 404"));
    }

    @Test
    void testGetTranslogFromDocument_Failure_NoSource() throws IOException {
        String json = "{\"found\": true}";
        InputStream inputStream = new ByteArrayInputStream(json.getBytes());

        when(metricRegistry.histogram(anyString())).thenReturn(histogram);
        when(metricRegistry.meter(anyString())).thenReturn(meter);
        when(restClient.performRequest(any(Request.class))).thenReturn(response);
        when(response.getStatusLine()).thenReturn(statusLine);
        when(statusLine.getStatusCode()).thenReturn(200);
        when(response.getEntity()).thenReturn(httpEntity);
        when(httpEntity.getContent()).thenReturn(inputStream);

        IOException ex = assertThrows(IOException.class,
                () -> esRestClient.getTranslogFromDocument("idx", "doc"));
        assertTrue(ex.getMessage().contains("No _source found"));
    }

    @Test
    void testGetTranslogFromDocument_Failure_NullTranslogResponse() throws IOException {
        String json = "{\"_source\": { \"translogResponse\": null }}";
        InputStream inputStream = new ByteArrayInputStream(json.getBytes());

        when(metricRegistry.histogram(anyString())).thenReturn(histogram);
        when(metricRegistry.meter(anyString())).thenReturn(meter);
        when(restClient.performRequest(any(Request.class))).thenReturn(response);
        when(response.getStatusLine()).thenReturn(statusLine);
        when(statusLine.getStatusCode()).thenReturn(200);
        when(response.getEntity()).thenReturn(httpEntity);
        when(httpEntity.getContent()).thenReturn(inputStream);

        IOException ex = assertThrows(IOException.class,
                () -> esRestClient.getTranslogFromDocument("idx", "doc"));
        assertTrue(ex.getMessage().contains("translogResponse is null"));
    }

    @Test
    void testDeleteDocumentsOlderThan_Success() throws IOException {
        String indexName = "test-index";
        String timestampField = "created_at";
        long epochMillis = 1700000000000L;

        String responseJson = "{\"took\": 15, \"deleted\": 150, \"batches\": 1}";
        InputStream inputStream = new ByteArrayInputStream(responseJson.getBytes());


        when(statusLine.getStatusCode()).thenReturn(200);
        when(httpEntity.getContent()).thenReturn(inputStream);

        long deletedCount = esRestClient.deleteDocumentsOlderThan(indexName, timestampField, epochMillis);

        assertEquals(150L, deletedCount);
        verify(restClient).performRequest(any(Request.class));
        verify(metricRegistry).meter(anyString());
        verify(metricRegistry).histogram(anyString());
    }

    @Test
    void testDeleteDocumentsOlderThan_Success_NoDeletedField() throws IOException {
        String responseJson = "{\"took\": 5, \"batches\": 0}";
        InputStream inputStream = new ByteArrayInputStream(responseJson.getBytes());

        when(statusLine.getStatusCode()).thenReturn(200);
        when(httpEntity.getContent()).thenReturn(inputStream);

        long deletedCount = esRestClient.deleteDocumentsOlderThan("test-index", "timestamp", 1000L);

        assertEquals(0L, deletedCount);
        verify(restClient).performRequest(any(Request.class));
    }

    @Test
    void testDeleteDocumentsOlderThan_Failure_Non200Status() throws IOException {
        when(statusLine.getStatusCode()).thenReturn(400);
        IOException exception = assertThrows(IOException.class, () ->
                esRestClient.deleteDocumentsOlderThan("test-index", "timestamp", 1000L));

        assertTrue(exception.getMessage().contains("Status code: 400"));
        verify(restClient).performRequest(any(Request.class));
    }

    @Test
    void testDeleteDocumentsOlderThan_ThrowsIOException() throws IOException {
        when(restClient.performRequest(any(Request.class))).thenThrow(new IOException("Network timeout"));

        assertThrows(IOException.class, () ->
                esRestClient.deleteDocumentsOlderThan("test-index", "timestamp", 1000L));

        verify(restClient).performRequest(any(Request.class));
    }
}

