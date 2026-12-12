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

package com.phonepe.platform.es.replication.plugin.rest;

import com.phonepe.platform.es.replication.plugin.ReplicationPluginESIntegTestCase;
import com.phonepe.platform.es.replicator.models.StoreLargeTranslogRequest;
import com.phonepe.platform.es.replicator.models.StoreLargeTranslogResponse;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewLatestShardRetentionLeaseSequenceResult;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xcontent.XContent;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.Map;
import java.util.UUID;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.awaitility.Awaitility.await;

public class RestStoreTranslogsTest extends ReplicationPluginESIntegTestCase {

    private static final String LARGE_TRANSLOG_INDEX = ".replication.large_translogs";

    public void testStoreTranslogs_SuccessfulStorage() throws Exception {
        String indexName = "test_store_success";
        prepareCreate(indexName)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put("index.translog.durability", "REQUEST")
                        .put("index.translog.flush_threshold_size", "512mb")
                        .put("index.refresh_interval", "-1")
                        .build())
                .get();
        var index = resolveIndex(indexName);
        ensureGreen();

        var clusterId = testClusterId();

        var resp = addRetentionLease(clusterId, indexName);
        assertEquals(1, resp.getResult().size());
        logger.info("Retention lease acquired for cluster: {}, index: {}, result: {}", clusterId, indexName, resp.getResult());

        for (int i = 0; i < 10; i++) {
            var documentId = UUID.randomUUID().toString();
            index(indexName, documentId, Map.of("field", "value_" + i));
        }

        refresh(indexName);
        ensureGreen();

        prepareCreate(LARGE_TRANSLOG_INDEX)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .build())
                .get();
        ensureGreen(LARGE_TRANSLOG_INDEX);

        var storeRequest = StoreLargeTranslogRequest.builder()
                .indexName(index.getName())
                .indexUUID(index.getUUID())
                .shardId(0)
                .fromSeqNo(0L)
                .toSeqNo(9L)
                .maxBatchSizeInBytes(32 * 1024 * 1024)
                .maxDocumentSizeInBatch(5 * 1024 * 1024)
                .legacyTranslogSupportEnabled(true)
                .largeTranslogIndexName(LARGE_TRANSLOG_INDEX)
                .build();

        var response = storeTranslogs(storeRequest);

        assertNotNull("Response should not be null", response);
        assertTrue("Response should be successful", response.isSuccess());
        assertNotNull("Document ID should not be null", response.getDocumentId());

        logger.info("Successfully stored translog with document ID: {}", response.getDocumentId());

        await().atMost(10, SECONDS).pollInterval(500, MILLISECONDS)
                .untilAsserted(() -> {
                    refresh(LARGE_TRANSLOG_INDEX);
                    long docCount = getDocCount(LARGE_TRANSLOG_INDEX);
                    assertEquals("Large translog index should have 1 document", 1L, docCount);
                });
    }

    public void testStoreTranslogs_InvalidSeqNoRange_ReturnsSuccessFalse() throws Exception {
        var indexName = "test_invalid_seqno";

        prepareCreate(indexName)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .build())
                .get();
        var index = resolveIndex(indexName);
        ensureGreen();

        prepareCreate(LARGE_TRANSLOG_INDEX)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .build())
                .get();
        ensureGreen(LARGE_TRANSLOG_INDEX);

        var storeRequest = StoreLargeTranslogRequest.builder()
                .indexName(index.getName())
                .indexUUID(index.getUUID())
                .shardId(0)
                .fromSeqNo(10L)
                .toSeqNo(5L)
                .maxBatchSizeInBytes(32 * 1024 * 1024)
                .maxDocumentSizeInBatch(5 * 1024 * 1024)
                .legacyTranslogSupportEnabled(true)
                .largeTranslogIndexName(LARGE_TRANSLOG_INDEX)
                .build();

        StoreLargeTranslogResponse response = storeTranslogs(storeRequest);
        assertFalse(response.isSuccess());
        assertTrue(response.getErrorMessage().contains("fromSeqNo cannot be greater than toSeqNo"));
    }

    public void testStoreTranslogs_InvalidJsonBody_ReturnsBadRequest() throws Exception {
        Request req = new Request("POST", RestStoreTranslogs.URL);
        req.setJsonEntity("{invalid json}");

        try {
            getRestClient().performRequest(req);
            fail("Should have thrown ResponseException for invalid JSON");
        } catch (ResponseException e) {
            assertEquals(RestStatus.BAD_REQUEST.getStatus(), e.getResponse().getStatusLine().getStatusCode());
            assertTrue(e.getMessage().contains("Invalid JSON body") || e.getMessage().contains("400"));
            logger.info("Correctly rejected invalid JSON body");
        }
    }

    public void testStoreTranslogs_EmptyChanges_ReturnsSuccessFalse() throws Exception {
        var indexName = "test_empty_changes";

        prepareCreate(indexName)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put("index.translog.durability", "REQUEST")
                        .build())
                .get();
        var index = resolveIndex(indexName);
        ensureGreen();

        prepareCreate(LARGE_TRANSLOG_INDEX)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .build())
                .get();
        ensureGreen(LARGE_TRANSLOG_INDEX);

        var storeRequest = StoreLargeTranslogRequest.builder()
                .indexName(index.getName())
                .indexUUID(index.getUUID())
                .shardId(0)
                .fromSeqNo(100L)
                .toSeqNo(110L)
                .maxBatchSizeInBytes(32 * 1024 * 1024)
                .maxDocumentSizeInBatch(5 * 1024 * 1024)
                .legacyTranslogSupportEnabled(true)
                .largeTranslogIndexName(LARGE_TRANSLOG_INDEX)
                .build();

        var response = storeTranslogs(storeRequest);
        assertNotNull("Response should not be null", response);
        assertFalse("Response should indicate failure", response.isSuccess());
        assertNotNull("Error message should be present", response.getErrorMessage());
        assertTrue("Error message should mention empty changes",
                response.getErrorMessage().contains("No changes returned"));
        logger.info("Correctly handled empty changes scenario");
    }

    public void testStoreTranslogs_DocumentIdGeneration() throws Exception {
        var indexName = "test_doc_id_generation";
        var docType = "_doc";

        prepareCreate(indexName)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put("index.translog.durability", "REQUEST")
                        .put("index.translog.flush_threshold_size", "512mb")
                        .build())
                .get();
        var index = resolveIndex(indexName);
        ensureGreen();

        var clusterId = testClusterId();

        var resp = addRetentionLease(clusterId, indexName);
        assertEquals(1, resp.getResult().size());

        for (int i = 0; i < 5; i++) {
            var documentId = UUID.randomUUID().toString();
            index(indexName, documentId, Map.of("field", "value_" + i));
        }

        refresh(indexName);
        ensureGreen();

        prepareCreate(LARGE_TRANSLOG_INDEX)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .build())
                .get();
        ensureGreen(LARGE_TRANSLOG_INDEX);

        var storeRequest = StoreLargeTranslogRequest.builder()
                .indexName(index.getName())
                .indexUUID(index.getUUID())
                .shardId(0)
                .fromSeqNo(0L)
                .toSeqNo(4L)
                .maxBatchSizeInBytes(32 * 1024 * 1024)
                .maxDocumentSizeInBatch(5 * 1024 * 1024)
                .legacyTranslogSupportEnabled(true)
                .largeTranslogIndexName(LARGE_TRANSLOG_INDEX)
                .build();

        var response = storeTranslogs(storeRequest);

        String expectedDocIdPattern = indexName + "_0_0_4";
        assertEquals("Document ID should match expected format", expectedDocIdPattern, response.getDocumentId());

        logger.info("Document ID correctly generated: {}", response.getDocumentId());
    }

    public void testStoreTranslogs_MultipleStorageOperations() throws Exception {
        var indexName = "test_multiple_storage";
        var docType = "_doc";

        prepareCreate(indexName)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put("index.translog.durability", "REQUEST")
                        .put("index.translog.flush_threshold_size", "512mb")
                        .build())
                .get();
        var index = resolveIndex(indexName);
        ensureGreen();

        var clusterId = testClusterId();

        var resp = addRetentionLease(clusterId, indexName);
        assertEquals(1, resp.getResult().size());

        for (int i = 0; i < 30; i++) {
            var documentId = UUID.randomUUID().toString();
            index(indexName, documentId, Map.of("field", "value_" + i));
        }

        refresh(indexName);
        ensureGreen();

        prepareCreate(LARGE_TRANSLOG_INDEX)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .build())
                .get();
        ensureGreen(LARGE_TRANSLOG_INDEX);

        var ranges = new long[][]{{0, 9}, {10, 19}, {20, 29}};

        for (var range : ranges) {
            var storeRequest = StoreLargeTranslogRequest.builder()
                    .indexName(index.getName())
                    .indexUUID(index.getUUID())
                    .shardId(0)
                    .fromSeqNo(range[0])
                    .toSeqNo(range[1])
                    .maxBatchSizeInBytes(32 * 1024 * 1024)
                    .maxDocumentSizeInBatch(5 * 1024 * 1024)
                    .largeTranslogIndexName(LARGE_TRANSLOG_INDEX)
                    .legacyTranslogSupportEnabled(true)
                    .build();

            var response = storeTranslogs(storeRequest);

            assertTrue("Response should be successful for range " + range[0] + "-" + range[1], response.isSuccess());
        }

        await().atMost(10, SECONDS).pollInterval(500, MILLISECONDS)
                .untilAsserted(() -> {
                    refresh(LARGE_TRANSLOG_INDEX);
                    long docCount = getDocCount(LARGE_TRANSLOG_INDEX);
                    assertEquals("Large translog index should have 3 documents", 3L, docCount);
                });
    }

    private StoreLargeTranslogResponse storeTranslogs(StoreLargeTranslogRequest request) throws IOException {
        Request req = new Request("POST", RestStoreTranslogs.URL);
        req.setJsonEntity(MAPPER.writeValueAsString(request));

        Response response = getRestClient().performRequest(req);
        return MAPPER.readValue(response.getEntity().getContent(), StoreLargeTranslogResponse.class);
    }

    private AddOrRenewLatestShardRetentionLeaseSequenceResult addRetentionLease(String clusterId, String indexName) throws IOException {
        Request req = new Request("POST", RestRetainLatestSequences.URL);
        req.addParameter("index", indexName);
        req.addParameter("clusterId", clusterId);
        Response response = getRestClient().performRequest(req);

        XContent xContent = XContentFactory.xContent(XContentType.JSON);
        XContentParser parser = createParser(xContent, response.getEntity().getContent());

        return AddOrRenewLatestShardRetentionLeaseSequenceResult.fromXContent(parser);
    }
}


