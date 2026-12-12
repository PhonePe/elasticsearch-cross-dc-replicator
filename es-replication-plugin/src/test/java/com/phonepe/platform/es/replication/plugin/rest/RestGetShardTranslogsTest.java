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
import com.phonepe.platform.es.replicator.models.EsGetTranslogChangesResponse;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewLatestShardRetentionLeaseSequenceResult;
import lombok.val;
import org.apache.commons.lang3.tuple.Pair;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.delete.DeleteResponse;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.index.Index;
import org.elasticsearch.xcontent.XContent;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.awaitility.Awaitility.await;

public class RestGetShardTranslogsTest extends ReplicationPluginESIntegTestCase {

    public void testShardTranslog() throws Exception {
        val random = new Random();
        val indexName = "shard_translog";
        val docType = "_doc";
        val updated = new HashSet<String>();
        val deleted = new HashSet<String>();
        val maxDoc = 100;
        prepareCreate(indexName)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put("index.translog.durability", "REQUEST")
                        .put("index.translog.flush_threshold_size", "512mb")
                        .put("index.refresh_interval", "-1")
                        .build())
                .get();
        val index = resolveIndex(indexName);
        ensureGreen();

        val clusterId =  testClusterId();

        //Acquire lease
        final var resp = addRetentionLease(clusterId, indexName);
        assertEquals(1,  resp.getResult().size());
        logger.info("Retention lease acquired for cluster: {}, index: {}, result: {}", clusterId, indexName, resp.getResult());

        //insert Documents
        val documents = IntStream.range(0, maxDoc).mapToObj(i -> {
            val documentId = UUID.randomUUID().toString();
            index(indexName, docType, documentId, Map.of("schemaKey", UUID.randomUUID().toString()));
            return Pair.of(i, documentId);
        }).collect(Collectors.toMap(Pair::getLeft, Pair::getRight));

        logger.info("Inserted {} documents", documents.size());
        assertEquals(maxDoc, documents.size());

        //update random Documents
        IntStream.range(0, maxDoc).forEach(i -> {
                    if (random.nextBoolean()) {
                        String documentId = documents.get(i);
                        index(indexName, docType, documentId, Map.of("schemaKeyUpdated", UUID.randomUUID().toString()));
                        updated.add(documentId);
                    }
                }
        );

        logger.info("Updated {} documents", updated.size());


        //Deleted random Documents
        IntStream.range(0, maxDoc).forEach(i -> {
                    if (random.nextBoolean()) {
                        String documentId = documents.get(i);
                        DeleteResponse response = client().prepareDelete(indexName, docType, documentId).get();
                        assertTrue(response.getResult() == DocWriteResponse.Result.DELETED);
                        deleted.add(documentId);
                    }
                }
        );

        logger.info("Deleted {} documents", deleted.size());

        refresh(indexName);
        ensureGreen();

        val expectedSeqNo = maxDoc + updated.size() + deleted.size() - 1;
        val expectedOperationsSize = maxDoc + updated.size() + deleted.size();

        logger.info("Querying translog - expectedSeqNo: {}, expectedOperationsSize: {}", expectedSeqNo, expectedOperationsSize);

        final long[] fromSeqNoHolder = new long[1];

        await().atMost(60, SECONDS).pollInterval(500, MILLISECONDS)
                .untilAsserted(() -> {
                    val changes = changes(index, 0, 0L, 300L, true);
                    assertNotNull("changes should not be null", changes);
                    assertNotNull("changes.getChanges() should not be null", changes.getChanges());

                    if (changes.getChanges().isEmpty()) {
                        logger.warn("First batch - getChanges is EMPTY! This ind translog is not retaining operations. MaxSeqNo: {}", changes.getMaxSeqNoOfUpdatesOrDeletes());
                    }

                    assertFalse("changes.getChanges() should not be empty", changes.getChanges().isEmpty());

                    logger.info("First batch - getChanges size: {}, expected: {}", changes.getChanges().size(), expectedOperationsSize);

                    assertEquals(expectedSeqNo, changes.getMaxSeqNoOfUpdatesOrDeletes());
                    assertEquals(expectedOperationsSize, changes.getChanges().size());

                    //Total uniq docs
                    assertEquals(0, Sets.difference(Set.copyOf(documents.values()),
                            changes.getDocumentIds().stream()
                                    .map(d -> d.replace("INDEX_",""))
                                    .map(d -> d.replace("DELETE_", ""))
                                    .collect(Collectors.toSet())).size());

                    //Delete docs
                    assertEquals(0, Sets.difference(deleted,
                            changes.getDocumentIds().stream()
                                    .filter(d -> d.startsWith("DELETE_"))
                                    .map(d -> d.replace("DELETE_", ""))
                                    .collect(Collectors.toSet())).size());

                    //Index+updated docs
                    assertEquals(0, Sets.difference(Set.copyOf(documents.values()),
                            changes.getDocumentIds().stream()
                                    .filter(d -> d.startsWith("INDEX_"))
                                    .map(d -> d.replace("INDEX_", ""))
                                    .collect(Collectors.toSet())).size());

                    fromSeqNoHolder[0] = changes.getChanges().get(expectedOperationsSize - 1).getSeqNo() + 1;
                });

        val fromSeqNo = fromSeqNoHolder[0];

        //insert again
        val newDocuments = IntStream.range(0, maxDoc).mapToObj(i -> {
            val documentId = UUID.randomUUID().toString();
            index(indexName, docType, documentId, Map.of("schemaKey", UUID.randomUUID().toString()));
            return Pair.of(i, documentId);
        }).collect(Collectors.toMap(Pair::getLeft, Pair::getRight));

        logger.info("Inserted {} new documents in second batch", newDocuments.size());
        assertEquals(maxDoc, newDocuments.size());

        refresh(indexName);
        ensureGreen();

        await().atMost(60, SECONDS).pollInterval(500, MILLISECONDS)
                .untilAsserted(() -> {
                    val newChanges = changes(index, 0, fromSeqNo, 400L, true);
                    assertNotNull("newChanges should not be null", newChanges);
                    assertNotNull("newChanges.getChanges() should not be null", newChanges.getChanges());

                    logger.info("Second batch - fromSeqNo: {}, getChanges size: {}, expected: {}", fromSeqNo, newChanges.getChanges().size(), maxDoc);

                    assertFalse("newChanges.getChanges() should not be empty", newChanges.getChanges().isEmpty());
                    assertEquals(maxDoc, newChanges.getChanges().size());
                    assertEquals(0, Sets.difference(Set.copyOf(newDocuments.values()),
                            newChanges.getDocumentIds().stream()
                                    .map(d -> d.replace("INDEX_",""))
                                    .collect(Collectors.toSet())).size());
                });

    }

    private EsGetTranslogChangesResponse changes(Index index, int shardId, long from, long to, boolean wasRetained) throws IOException {
        Request req = new Request("GET", RestGetShardTranslogs.URL);
        req.addParameter("indexName", index.getName());
        req.addParameter("indexUUID", index.getUUID());
        req.addParameter("shardId", Integer.toString(shardId));
        req.addParameter("fromSeqNo", Long.toString(from));
        req.addParameter("maxBatchSizeInBytes", Long.toString(32 * 1024 * 1024));
        req.addParameter("maxDocumentSizeInBatch", Long.toString(5 * 1024 * 1024));
        req.addParameter("toSeqNo", Long.toString(to));
        req.addParameter("preferTranslog", Boolean.toString(wasRetained));
        Response response = getRestClient()
                .performRequest(req);
        return MAPPER.readValue(response.getEntity().getContent(), EsGetTranslogChangesResponse.class);

    }

    private AddOrRenewLatestShardRetentionLeaseSequenceResult addRetentionLease(String clusterId, String indexName) throws IOException {
        Request req = new Request("POST", RestRetainLatestSequences.URL);
        req.addParameter("index", indexName);
        req.addParameter("clusterId", clusterId);
        Response response = getRestClient()
                .performRequest(req);

        XContent xContent = XContentFactory.xContent(XContentType.JSON);
        XContentParser parser = createParser(xContent, response.getEntity().getContent());


        return AddOrRenewLatestShardRetentionLeaseSequenceResult.fromXContent(parser);
    }

}