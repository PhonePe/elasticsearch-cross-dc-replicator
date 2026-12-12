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

package com.phonepe.platform.es.replication.plugin.actions.changes;
import com.phonepe.platform.es.replication.plugin.ReplicationPlugin;
import java.util.Collection;
import java.util.Collections;
import java.util.Objects;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardNotFoundException;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.xcontent.XContentType;
import org.junit.Test;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import org.mockito.Mockito;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class TransportGetChangesActionTest extends ESSingleNodeTestCase {

    private final Task mockTask = Mockito.mock(Task.class);

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return Collections.singletonList(ReplicationPlugin.class);
    }

    @Override
    protected boolean resetNodeAfterTest() {
        return true;
    }

    public void testGetChangesWithValidRanges() throws IOException {
        String indexName = "test-index";
        IndexService indexService = createTestIndex(indexName);

        int noOfDocs = populateRandomDocs(indexName);

        int iterations = randomIntBetween(8, 32);
        IndexShard indexShard = indexService.getShard(0);

        TransportGetChangesAction transportAction = node().injector().getInstance(TransportGetChangesAction.class);

        for (int iter = 0; iter < iterations; iter++) {
            int from = randomIntBetween(0, noOfDocs - 1);
            int to = randomIntBetween(from, noOfDocs - 1);

            List<Translog.Operation> operations = transportAction.getHistoryOfOperationsWithSizeLimit(indexShard, from, to, 32 * 1024 * 1024, 5 * 1024 * 1024);

            final List<Long> seenSeqNos = operations.stream().map(Translog.Operation::seqNo).collect(Collectors.toList());
            final List<Long> expectedSeqNos = LongStream.rangeClosed(from, to).boxed().collect(Collectors.toList());
            assertThat(seenSeqNos, equalTo(expectedSeqNos));
        }
    }

    // TODO discuss : contract change
    public void testGetChangesForRangesWithNoOperations() throws IOException, InterruptedException {
        String indexName = "test-index";
        IndexService indexService = createTestIndex(indexName);

        int noOfDocs = populateRandomDocs(indexName);

        IndexShard indexShard = indexService.getShard(0);

//        List<Translog.Operation> operations = transportAction.getHistoryOfOperations(indexShard, noOfDocs+1, noOfDocs+100);
//        assertEquals(0, operations.size());

        CountDownLatch latch = new CountDownLatch(1);
        TransportGetChangesAction transportAction = node().injector().getInstance(TransportGetChangesAction.class);
        transportAction.execute(
                mockTask,
                new GetChangesRequest(indexShard.shardId(), noOfDocs+1, noOfDocs+100, 32 * 1024 * 1024, 5 * 1024 * 1024),
                new ActionListener<>() {
                    @Override
                    public void onResponse(final GetChangesResponse response) {
                        if(Objects.nonNull(response.getChanges()) && response.getChanges().size() != 0) {
                            fail("Expected no changes, but got: " + response.getChanges());
                        }
                        latch.countDown();
                    }

                    @Override
                    public void onFailure(final Exception e) {
                        fail();
                    }
                });
        latch.await();
    }

    // TODO discuss
    public void testGetChangesForRangesWithPartialOverlap() throws InterruptedException {
        String indexName = "test-index";
        IndexService indexService = createTestIndex(indexName);

        int noOfDocs = populateRandomDocs(indexName);

        IndexShard indexShard = indexService.getShard(0);

//        List<Translog.Operation> operations = transportAction.getHistoryOfOperations(
//                indexShard, noOfDocs-1, noOfDocs+100);
//        assertEquals(1, operations.size());

        CountDownLatch latch = new CountDownLatch(1);

        TransportGetChangesAction transportAction = node().injector().getInstance(TransportGetChangesAction.class);
        transportAction.execute(
                mockTask,
                new GetChangesRequest(indexShard.shardId(), noOfDocs-1, noOfDocs+100, 32 * 1024 * 1024, 5 * 1024 * 1024),
                new ActionListener<>() {
                    @Override
                    public void onResponse(final GetChangesResponse response) {
                        if(Objects.nonNull(response.getChanges()) && response.getChanges().size() != 1) {
                            fail("Expected one changes, but got: " + response.getChanges());
                        }
                        latch.countDown();
                    }

                    @Override
                    public void onFailure(final Exception e) {
                        fail();
                    }
                });
        latch.await();
    }

    @Test
    public void testExceptionIsThrownIfIndexDoesNotExists() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Exception> reference = new AtomicReference<>();
        TransportGetChangesAction transportAction = node().injector().getInstance(TransportGetChangesAction.class);

        transportAction.execute(
                mockTask,
                new GetChangesRequest(new ShardId(new Index("test_index_non_existent", "U123"), 0), 0, 10, 32 * 1024 * 1024, 5 * 1024 * 1024),
                new ActionListener<GetChangesResponse>() {
                    @Override
                    public void onResponse(final GetChangesResponse response) {
                        fail();
                    }

                    @Override
                    public void onFailure(final Exception e) {
                        reference.set(e);
                        latch.countDown();
                    }
                });

        latch.await();
        assertNotNull(reference.get());
        assertThat(reference.get(), instanceOf(IndexNotFoundException.class));
    }

    @Test
    public void testExceptionThrownIfShardDoesNotExists() throws InterruptedException {
        int numberOfShards = randomIntBetween(1, 5);
        IndexService indexService = createIndex("test_index", Settings.builder().put("index.number_of_shards", numberOfShards).build());
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Exception> reference = new AtomicReference<>();

        TransportGetChangesAction transportAction = node().injector().getInstance(TransportGetChangesAction.class);
        transportAction.execute(
                mockTask,
                new GetChangesRequest(new ShardId(indexService.getMetadata().getIndex(), numberOfShards), 0, 10, 32 * 1024 * 1024, 5 * 1024 * 1024),
                new ActionListener<GetChangesResponse>() {
                    @Override
                    public void onResponse(final GetChangesResponse response) {
                        fail();
                    }

                    @Override
                    public void onFailure(final Exception e) {
                        reference.set(e);
                        latch.countDown();
                    }
                });
        latch.await();
        assertNotNull(reference.get());
        assertThat(reference.get(), instanceOf(ShardNotFoundException.class));
    }

    public void testGetChangesFromTranslogSource() throws IOException {
        String indexName = "translog-test";
        IndexService indexService = createTestIndex(indexName);
        IndexShard indexShard = indexService.getShard(0);
        TransportGetChangesAction transportAction = node().injector().getInstance(TransportGetChangesAction.class);

        int noOfDocs = 10;
        for (int i = 0; i < noOfDocs; i++) {
            client().prepareIndex()
                    .setIndex(indexName)
                    .setId(Integer.toString(i))
                    .setSource("{\"field\":\"value" + i + "\"}", XContentType.JSON).get();
        }

        List<Translog.Operation> operations = transportAction.getHistoryOfOperationsWithSizeLimit(
                indexShard, 0, noOfDocs - 1, 1024 * 1024, 5 * 1024 * 1024);

        assertEquals("Should find all docs in Translog", noOfDocs, operations.size());
        assertThat(operations.get(0), instanceOf(Translog.Index.class));
    }

    public void testGetChangesFromIndexSource() throws IOException {
        String indexName = "index-test";
        IndexService indexService = createTestIndex(indexName);
        IndexShard indexShard = indexService.getShard(0);
        TransportGetChangesAction transportAction = node().injector().getInstance(TransportGetChangesAction.class);

        int noOfDocs = 10;
        for (int i = 0; i < noOfDocs; i++) {
            client().prepareIndex()
                    .setIndex(indexName)
                    .setId(Integer.toString(i))
                    .setSource("{\"field\":\"value" + i + "\"}", XContentType.JSON).get();
        }
        client().admin().indices().prepareFlush(indexName).setForce(true).get();

        List<Translog.Operation> operations = transportAction.getHistoryOfOperationsWithSizeLimit(
                indexShard, 0, noOfDocs - 1, 1024 * 1024, 5 * 1024 * 1024);

        assertEquals("Should find all docs in Lucene Index", noOfDocs, operations.size());
    }

    public void testSizeLimitBreaksLoop() throws IOException {
        String indexName = "size-limit-test";
        IndexService indexService = createTestIndex(indexName);
        IndexShard indexShard = indexService.getShard(0);
        TransportGetChangesAction transportAction = node().injector().getInstance(TransportGetChangesAction.class);

        for (int i = 0; i < 20; i++) {
            client().prepareIndex()
                    .setIndex(indexName)
                    .setId(Integer.toString(i))
                    .setSource("{\"data\":\"" + "a".repeat(1000) + "\"}", XContentType.JSON).get();
        }
        long tinyLimit = 2000;
        List<Translog.Operation> operations = transportAction.getHistoryOfOperationsWithSizeLimit(
                indexShard, 0, 20, tinyLimit, 5 * 1024 * 1024);
        assertTrue("Operations count should be limited by size", operations.size() < 10);
    }

    public void testMaxDocumentSizeBatchedAlone() throws IOException {
        String indexName = "size-limit-test";
        IndexService indexService = createTestIndex(indexName);
        IndexShard indexShard = indexService.getShard(0);
        TransportGetChangesAction transportAction = node().injector().getInstance(TransportGetChangesAction.class);
        String largeValue = new String(new char[500 * 1024]).replace('\0', 'a');
        client().prepareIndex()
                .setIndex(indexName)
                .setId("0")
                .setSource("{\"data\":\"" + largeValue + "\"}", XContentType.JSON)
                .get();
        List<Translog.Operation> operations = transportAction.getHistoryOfOperationsWithSizeLimit(
                indexShard, 0, 20, 32 * 100 * 100, 1);
        assertEquals("Operations count should be one", 1,operations.size());
    }

    private int populateRandomDocs(final String indexName) {
        final Client client = client();
        int noOfDocs = randomIntBetween(10, 1024);
        for (int i = 0; i < noOfDocs; i++) {
            client.prepareIndex(indexName)
                    .setSource("{}", XContentType.JSON)
                    .get();
        }
        return noOfDocs;
    }

    private IndexService createTestIndex(final String indexName) {
        Settings settings = Settings.builder()
                .put("index.number_of_shards", 1)
                .put("index.number_of_replicas", 0)
                .put(IndexSettings.INDEX_SOFT_DELETES_SETTING.getKey(), true)
                .build();
        return createIndex(indexName, settings);
    }
}