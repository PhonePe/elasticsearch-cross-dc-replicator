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

import com.phonepe.platform.es.replicator.models.EsCreateIndexRequest;
import com.phonepe.platform.es.replicator.models.FetchIndicesMetadataRequest;
import com.phonepe.platform.es.replicator.models.ReplayTranslogChangesRequest;
import com.phonepe.platform.es.replicator.models.StoreLargeTranslogRequest;
import com.phonepe.platform.es.replicator.models.UpdateSettingRequest;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewRetentionLeaseRequest;
import org.apache.http.HttpEntity;
import org.apache.http.client.methods.HttpDelete;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.entity.ContentType;
import org.apache.http.nio.entity.NByteArrayEntity;
import org.elasticsearch.action.admin.indices.mapping.put.PutMappingRequest;
import org.elasticsearch.client.Request;
import org.elasticsearch.xcontent.XContentType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith; // Import added
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension; // Import added

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class RequestConvertersTest {

    @Mock
    private StoreLargeTranslogRequest storeRequest;

    @Test
    void testApplyTranslog_CreatesCorrectRequest() throws IOException {
        // Arrange
        final ReplayTranslogChangesRequest replayRequest = new ReplayTranslogChangesRequest();
        replayRequest.setIndexName("test-index");
        replayRequest.setShardId(0);

        // Act
        final Request request = RequestConverters.applyTranslog(replayRequest);

        // Assert
        assertNotNull(request);
        assertEquals("POST", request.getMethod());
        assertEquals("_plugin/replication/translog/replay", request.getEndpoint());
        assertNotNull(request.getEntity());
    }

    @Test
    void testApplyTranslog_WithNullRequest_ThrowsException() {
        // Act & Assert
        assertThrows(NullPointerException.class, () -> RequestConverters.applyTranslog(null));
    }

    @Test
    void testFetchMetaData_CreatesCorrectRequest() throws IOException {
        // Arrange
        final FetchIndicesMetadataRequest metadataRequest = new FetchIndicesMetadataRequest();
        metadataRequest.setIndexName("test-index");
        metadataRequest.setIndexUuid("test-uuid-123");

        // Act
        final Request request = RequestConverters.fetchMetaData(metadataRequest);

        // Assert
        assertNotNull(request);
        assertEquals("GET", request.getMethod());
        assertEquals("_plugin/replication/index/metadata", request.getEndpoint());

        // Verify parameters are set
        final Map<String, String> params = request.getParameters();
        assertEquals("test-index", params.get("indexName"));
        assertEquals("test-uuid-123", params.get("indexUUID"));
    }

    @Test
    void testFetchMetaData_WithEmptyIndexName() throws IOException {
        // Arrange
        final FetchIndicesMetadataRequest metadataRequest = new FetchIndicesMetadataRequest();
        metadataRequest.setIndexName("");
        metadataRequest.setIndexUuid("test-uuid");

        // Act
        final Request request = RequestConverters.fetchMetaData(metadataRequest);

        // Assert
        assertNotNull(request);
        final Map<String, String> params = request.getParameters();
        assertEquals("", params.get("indexName"));
    }

    @Test
    void testCreateMapping_WithSingleIndex() throws IOException {
        // Arrange
        final PutMappingRequest putMappingRequest = new PutMappingRequest("test-index");
        putMappingRequest.source("{\"properties\":{\"field1\":{\"type\":\"text\"}}}", XContentType.JSON);

        // Act
        final Request request = RequestConverters.createMapping(putMappingRequest);

        // Assert
        assertNotNull(request);
        assertEquals("POST", request.getMethod());
        assertEquals("/_plugin/replication/metadata/update", request.getEndpoint());

        final Map<String, String> params = request.getParameters();
        assertEquals("test-index", params.get("index"));
        assertNotNull(request.getEntity());
    }

    @Test
    void testCreateMapping_WithMultipleIndices() throws IOException {
        // Arrange
        final PutMappingRequest putMappingRequest = new PutMappingRequest("index1", "index2", "index3");
        putMappingRequest.source("{\"properties\":{\"field1\":{\"type\":\"keyword\"}}}", XContentType.JSON);

        // Act
        final Request request = RequestConverters.createMapping(putMappingRequest);

        // Assert
        assertNotNull(request);
        assertEquals("POST", request.getMethod());

        final Map<String, String> params = request.getParameters();
        final String indexParam = params.get("index");
        assertNotNull(indexParam);
        assertTrue(indexParam.contains("index1"));
        assertTrue(indexParam.contains("index2"));
        assertTrue(indexParam.contains("index3"));
        assertTrue(indexParam.contains(","));
    }

    @Test
    void testCreateSettingRequest_CreatesCorrectRequest() throws IOException {
        // Arrange
        final UpdateSettingRequest updateSettingRequest = new UpdateSettingRequest();
        updateSettingRequest.setIndexNamePattern("test-index");
        final Map<String, Object> settings = new HashMap<>();
        settings.put("number_of_replicas", 2);
        updateSettingRequest.setSettings(settings);

        // Act
        final Request request = RequestConverters.createSettingRequest(updateSettingRequest);

        // Assert
        assertNotNull(request);
        assertEquals("POST", request.getMethod());
        assertEquals("/_plugin/replication/settings/update", request.getEndpoint());
        assertNotNull(request.getEntity());
    }

    @Test
    void testCreateSettingRequest_WithEmptySettings() throws IOException {
        // Arrange
        final UpdateSettingRequest updateSettingRequest = new UpdateSettingRequest();
        updateSettingRequest.setIndexNamePattern("test-index");
        updateSettingRequest.setSettings(Collections.emptyMap());

        // Act
        final Request request = RequestConverters.createSettingRequest(updateSettingRequest);

        // Assert
        assertNotNull(request);
        assertNotNull(request.getEntity());
    }

    @Test
    void testAddOrRenewRetentionLeaseRequest_CreatesCorrectRequest() throws IOException {
        // Arrange
        final AddOrRenewRetentionLeaseRequest leaseRequest = AddOrRenewRetentionLeaseRequest.builder()
                .clusterId("test-cluster")
                .indexName("test-index")
                .indexUUID("test-uuid")
                .shardId(0)
                .retainingSequenceNumber(100L)
                .build();

        // Act
        final Request request = RequestConverters.addOrRenewRetentionLeaseRequest(leaseRequest);

        // Assert
        assertNotNull(request);
        assertEquals("POST", request.getMethod());
        assertEquals("_plugin/replication/lease", request.getEndpoint());
        assertNotNull(request.getEntity());
    }

    @Test
    void testAddOrRenewRetentionLeaseRequest_WithLargeSequenceNumber() throws IOException {
        // Arrange
        final AddOrRenewRetentionLeaseRequest leaseRequest = AddOrRenewRetentionLeaseRequest.builder()
                .clusterId("cluster-1")
                .indexName("index-1")
                .indexUUID("uuid-1")
                .shardId(5)
                .retainingSequenceNumber(Long.MAX_VALUE)
                .build();

        // Act
        final Request request = RequestConverters.addOrRenewRetentionLeaseRequest(leaseRequest);

        // Assert
        assertNotNull(request);
        assertNotNull(request.getEntity());
    }

    @Test
    void testRetainLatestCheckpoints_WithSingleIndex() {
        // Act
        final Request request = RequestConverters.retainLatestCheckpoints("test-cluster", "index1");

        // Assert
        assertNotNull(request);
        assertEquals("POST", request.getMethod());
        assertEquals("/_plugin/replication/lease/retain", request.getEndpoint());

        final Map<String, String> params = request.getParameters();
        assertEquals("index1", params.get("index"));
        assertEquals("test-cluster", params.get("clusterId"));
    }

    @Test
    void testRetainLatestCheckpoints_WithMultipleIndices() {
        // Act
        final Request request = RequestConverters.retainLatestCheckpoints("cluster-1", "index1", "index2", "index3");

        // Assert
        assertNotNull(request);
        assertEquals("POST", request.getMethod());

        final Map<String, String> params = request.getParameters();
        String indexParam = params.get("index");
        assertEquals("index1,index2,index3", indexParam);
        assertEquals("cluster-1", params.get("clusterId"));
    }

    @Test
    void testRetainLatestCheckpoints_WithNoIndices() {
        // Act
        final Request request = RequestConverters.retainLatestCheckpoints("test-cluster");

        // Assert
        assertNotNull(request);
        assertEquals("POST", request.getMethod());

        final Map<String, String> params = request.getParameters();
        assertEquals("", params.get("index"));
        assertEquals("test-cluster", params.get("clusterId"));
    }

    @Test
    void testRetainLatestCheckpoints_WithEmptyClusterId() {
        // Act
        final Request request = RequestConverters.retainLatestCheckpoints("", "index1");

        // Assert
        assertNotNull(request);
        final Map<String, String> params = request.getParameters();
        assertEquals("", params.get("clusterId"));
    }

    @Test
    void testCreateIndex_CreatesCorrectRequest() throws IOException {
        // Arrange
        final EsCreateIndexRequest createIndexRequest = new EsCreateIndexRequest();
        createIndexRequest.setIndexName("new-index");
        createIndexRequest.setSettings(new HashMap<>()); // Initialize settings to avoid NPE

        // Act
        final Request request = RequestConverters.createIndex(createIndexRequest);

        // Assert
        assertNotNull(request);
        assertEquals("POST", request.getMethod());
        assertEquals("_plugin/replication/create/index", request.getEndpoint());
        assertNotNull(request.getEntity());
    }

    @Test
    void testCreateContentType_WithJSON() {
        // Act
        final ContentType contentType = RequestConverters.createContentType(XContentType.JSON);

        // Assert
        assertNotNull(contentType);
        assertEquals("application/json", contentType.getMimeType());
    }

    @Test
    void testCreateContentType_WithCBOR() {
        // Act
        final ContentType contentType = RequestConverters.createContentType(XContentType.CBOR);

        // Assert
        assertNotNull(contentType);
        assertEquals("application/cbor", contentType.getMimeType());
    }

    @Test
    void testCreateContentType_WithSMILE() {
        // Act
        final ContentType contentType = RequestConverters.createContentType(XContentType.SMILE);

        // Assert
        assertNotNull(contentType);
        assertEquals("application/smile", contentType.getMimeType());
    }

    @Test
    void testShardRetentionLeaseWithCheckpointRequest_CreatesCorrectRequest() {
        // Act
        final Request request = RequestConverters.shardRetentionLeaseWithCheckpointRequest("test-index", 0);

        // Assert
        assertNotNull(request);
        assertEquals("GET", request.getMethod());
        assertEquals("/test-index/_stats", request.getEndpoint());

        final Map<String, String> params = request.getParameters();
        assertEquals("shards", params.get("level"));

        final String filterPath = params.get("filter_path");
        assertNotNull(filterPath);
        assertTrue(filterPath.contains("shards.0"));
        assertTrue(filterPath.contains("retention_leases"));
        assertTrue(filterPath.contains("local_checkpoint"));
        assertTrue(filterPath.contains("routing.primary"));
    }

    @Test
    void testShardRetentionLeaseWithCheckpointRequest_WithDifferentShardIds() {
        // Test with shard ID 5
        final Request request1 = RequestConverters.shardRetentionLeaseWithCheckpointRequest("index-1", 5);
        final Map<String, String> params1 = request1.getParameters();
        final String filterPath1 = params1.get("filter_path");
        assertTrue(filterPath1.contains("shards.5"));

        // Test with shard ID 10
        final Request request2 = RequestConverters.shardRetentionLeaseWithCheckpointRequest("index-2", 10);
        final Map<String, String> params2 = request2.getParameters();
        final String filterPath2 = params2.get("filter_path");
        assertTrue(filterPath2.contains("shards.10"));
    }

    @Test
    void testShardRetentionLeaseWithCheckpointRequest_WithSpecialCharactersInIndexName() {
        // Act
        final Request request = RequestConverters.shardRetentionLeaseWithCheckpointRequest("test-index-2024", 0);

        // Assert
        assertNotNull(request);
        assertEquals("/test-index-2024/_stats", request.getEndpoint());
    }

    @Test
    void testShardRetentionLeaseWithCheckpointRequest_VerifyFilterPathFormat() {
        // Act
        final Request request = RequestConverters.shardRetentionLeaseWithCheckpointRequest("my-index", 3);

        // Assert
        final Map<String, String> params = request.getParameters();
        final String filterPath = params.get("filter_path");

        // Verify the exact filter_path format
        final String expected = "**.shards.3.retention_leases.*,**.shards.3.seq_no.local_checkpoint,**.shards.3.routing.primary";
        assertEquals(expected, filterPath);
    }

    @Test
    void testCreateEntity_WithEmptyParams() throws IOException {
        // Arrange
        final AddOrRenewRetentionLeaseRequest leaseRequest = AddOrRenewRetentionLeaseRequest.builder()
                .clusterId("test")
                .indexName("index")
                .indexUUID("uuid")
                .shardId(0)
                .retainingSequenceNumber(0L)
                .build();

        // Act
        final HttpEntity entity = RequestConverters.createEntity(leaseRequest, XContentType.JSON);

        // Assert
        assertNotNull(entity);
        assertTrue(entity.getContentLength() > 0);
        assertEquals("application/json", entity.getContentType().getValue());
    }

    @Test
    void testApplyTranslog_WithCompleteRequest() throws IOException {
        // Arrange
        final ReplayTranslogChangesRequest replayRequest = new ReplayTranslogChangesRequest();
        replayRequest.setIndexName("complete-index");
        replayRequest.setShardId(2);
        replayRequest.setMaxSeqNoOfUpdatesOrDeletes(1000L);

        // Act
        final Request request = RequestConverters.applyTranslog(replayRequest);

        // Assert
        assertNotNull(request);
        assertEquals("POST", request.getMethod());
        final HttpEntity entity = request.getEntity();
        assertNotNull(entity);
        assertTrue(entity.getContentLength() > 0);
    }

    @Test
    void testFetchMetaData_WithSpecialCharactersInUUID() throws IOException {
        // Arrange
        final FetchIndicesMetadataRequest metadataRequest = new FetchIndicesMetadataRequest();
        metadataRequest.setIndexName("test-index");
        metadataRequest.setIndexUuid("uuid-with-dashes-123-456");

        // Act
        final Request request = RequestConverters.fetchMetaData(metadataRequest);

        // Assert
        final Map<String, String> params = request.getParameters();
        assertEquals("uuid-with-dashes-123-456", params.get("indexUUID"));
    }

    @Test
    void testRetainLatestCheckpoints_WithVeryLongIndexNames() {
        // Act
        final Request request = RequestConverters.retainLatestCheckpoints(
                "cluster-1",
                "very-long-index-name-with-many-characters-2024-01-01",
                "another-long-index-name-with-timestamp-2024-02-01"
        );

        // Assert
        assertNotNull(request);
        final Map<String, String> params = request.getParameters();
        final String indexParam = params.get("index");
        assertTrue(indexParam.contains("very-long-index-name-with-many-characters-2024-01-01"));
        assertTrue(indexParam.contains("another-long-index-name-with-timestamp-2024-02-01"));
    }

    @Test
    void testShardRetentionLeaseWithCheckpointRequest_WithNegativeShardId() {
        // Act - Even though negative shard IDs are invalid, the method should handle it
        final Request request = RequestConverters.shardRetentionLeaseWithCheckpointRequest("test-index", -1);

        // Assert
        assertNotNull(request);
        final Map<String, String> params = request.getParameters();
        final String filterPath = params.get("filter_path");
        assertTrue(filterPath.contains("shards.-1"));
    }

    @Test
    void testShardRetentionLeaseWithCheckpointRequest_WithLargeShardId() {
        // Act
        final Request request = RequestConverters.shardRetentionLeaseWithCheckpointRequest("test-index", 9999);

        // Assert
        assertNotNull(request);
        final Map<String, String> params = request.getParameters();
        final String filterPath = params.get("filter_path");
        assertTrue(filterPath.contains("shards.9999"));
    }

    @Test
    void testStoreLargeTranslog_CreatesCorrectPostRequest() throws IOException {
        Request request = RequestConverters.storeLargeTranslog(storeRequest);

        assertEquals(HttpPost.METHOD_NAME, request.getMethod());
        assertEquals("/_plugin/replication/translog/store", request.getEndpoint());

        assertInstanceOf(NByteArrayEntity.class, request.getEntity());
        assertEquals("application/json", request.getEntity().getContentType().getValue());
    }

    @Test
    void testDeleteDocumentFromIndex_CreatesCorrectDeleteRequest() {
        String indexName = "test-index-v1";
        String documentId = "doc_12345";

        Request request = RequestConverters.deleteDocumentFromIndex(indexName, documentId);

        assertEquals(HttpDelete.METHOD_NAME, request.getMethod());
        assertEquals("/test-index-v1/_doc/doc_12345", request.getEndpoint());
    }

    @Test
    void testGetDocumentFromIndex_CreatesCorrectGetRequest() {
        String indexName = "billing-index";
        String documentId = "txn_98765";

        Request request = RequestConverters.getDocumentFromIndex(indexName, documentId);

        assertEquals(HttpGet.METHOD_NAME, request.getMethod());
        assertEquals("/billing-index/_doc/txn_98765", request.getEndpoint());
    }

    @Test
    void testDeleteByQueryOlderThan_CreatesCorrectRequest() throws IOException {
        String indexName = "large-translog-index";
        String timestampField = "storedAt";
        long epochMillis = 1700000000000L;

        Request request = RequestConverters.deleteByQueryOlderThan(indexName, timestampField, epochMillis);

        assertNotNull(request);
        assertEquals(HttpPost.METHOD_NAME, request.getMethod());
        assertEquals("/large-translog-index/_delete_by_query", request.getEndpoint());

        HttpEntity entity = request.getEntity();
        assertNotNull(entity);

        assertTrue(entity.getContentType().getValue().contains("application/json"));

        ByteArrayOutputStream os = new ByteArrayOutputStream();
        entity.writeTo(os);
        String jsonBody = os.toString("UTF-8");

        String expectedJson = "{\"query\":{\"range\":{\"storedAt\":{\"lt\":1700000000000}}}}";
        assertEquals(expectedJson, jsonBody);
    }
}