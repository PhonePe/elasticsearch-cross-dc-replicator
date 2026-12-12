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

package com.phonepe.plaftorm.es.replicator.commons.estimator;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.phonepe.plaftorm.es.replicator.commons.exceptions.TranslogPayloadTooLargeException;
import com.phonepe.platform.es.replicator.models.SerializedTranslog;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import lombok.val;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.RandomUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TranslogChangesAssemblerTest {

    static ObjectMapper mapper = new ObjectMapper();

    @Test
    public void testSingleFragmentIsCreated() throws Exception {
        // two messages of size 100 should fit in a single fragment of 1KB
        TestTranslogs result = getTestTranslogs(2, () -> RandomUtils.nextInt(1, 100));
        val translogChanges = result.translogChanges;
        val translogs = result.translogsList;

        String json = mapper.writeValueAsString(translogChanges);
        TranslogChangesFragmenter assembler = new TranslogChangesFragmenter(
                translogChanges.getIndexName(),
                translogChanges.getShardId(),
                System.currentTimeMillis(),
                translogChanges.getMaxSeqNoOfUpdatesOrDeletes(),
                1000);
        val fragments = assembler.fragment(translogs);
        Assertions.assertEquals(1, fragments.size());
        Assertions.assertEquals(json.length(), assembler.currentSize);
        Assertions.assertEquals(result.translogsList.size(), fragments.stream().mapToInt(x -> x.getTranslogs().size()).sum());
    }

    @Test
    public void testSingleFragmentIsAssembled() throws Exception {
        TestTranslogs result = getTestTranslogs(1, () -> RandomUtils.nextInt(1, 100));
        val translogs = result.translogsList;
        TranslogChanges translogChanges = result.translogChanges;

        String json = mapper.writeValueAsString(translogChanges);
        TranslogChangesFragmenter assembler = new TranslogChangesFragmenter(
                translogChanges.getIndexName(),
                translogChanges.getShardId(),
                System.currentTimeMillis(),
                translogChanges.getMaxSeqNoOfUpdatesOrDeletes(),
                1000);
        val fragments = assembler.fragment(translogs);
        Assertions.assertEquals(1, fragments.size());
        Assertions.assertEquals(json.length(), assembler.currentSize);
        Assertions.assertEquals(result.translogsList.size(), fragments.stream().mapToInt(x -> x.getTranslogs().size()).sum());
    }

    @Test
    public void testNothingIsAssembledIfMaxSizeIsViolated()  {
        TestTranslogs result = getTestTranslogs(1, () -> RandomUtils.nextInt(1, 100));
        val translogChanges = result.translogChanges;
        TranslogChangesFragmenter assembler = new TranslogChangesFragmenter(
                translogChanges.getIndexName(),
                translogChanges.getShardId(),
                System.currentTimeMillis(),
                translogChanges.getMaxSeqNoOfUpdatesOrDeletes(),
                10);
        Assertions.assertThrows(TranslogPayloadTooLargeException.class, () -> assembler.fragment(translogChanges.getTranslogs()));
    }

    @Test
    public void testNothingIsAssembledIfAtLeastOneTranslogIsLarge()  {
        AtomicInteger atomicInteger = new AtomicInteger();
        TestTranslogs result = getTestTranslogs(4, () -> {
            if (atomicInteger.incrementAndGet() == 4) return 600;
            return RandomUtils.nextInt(1, 100);
        });
        val translogChanges = result.translogChanges;
        TranslogChangesFragmenter assembler = new TranslogChangesFragmenter(
                translogChanges.getIndexName(),
                translogChanges.getShardId(),
                System.currentTimeMillis(),
                translogChanges.getMaxSeqNoOfUpdatesOrDeletes(),
                500);
        Assertions.assertThrows(TranslogPayloadTooLargeException.class, () -> assembler.fragment(translogChanges.getTranslogs()));
    }

    @Test
    public void testTwoEvenFragmentsAreCreated() throws Exception {
        // four translogs, two batches should be created each containing two translogs
        TestTranslogs result = getTestTranslogs(4, () -> 50);
        val translogChanges = result.translogChanges;
        TranslogChangesFragmenter assembler = new TranslogChangesFragmenter(
                translogChanges.getIndexName(),
                translogChanges.getShardId(),
                System.currentTimeMillis(),
                translogChanges.getMaxSeqNoOfUpdatesOrDeletes(),
                400);

        val fragments = assembler.fragment(translogChanges.getTranslogs());
        Assertions.assertEquals(2, fragments.size());
        Assertions.assertEquals(result.translogsList.size(), fragments.stream().mapToInt(x -> x.getTranslogs().size()).sum());
    }

    @Test
    public void testTwoUnvevenFragmentsAreCreated() throws Exception {
        // first batch should have 3 translogs and other 5
        TestTranslogs result = getTestTranslogs(5, () -> 50);
        val translogChanges = result.translogChanges;
        TranslogChangesFragmenter assembler = new TranslogChangesFragmenter(
                translogChanges.getIndexName(),
                translogChanges.getShardId(),
                System.currentTimeMillis(),
                translogChanges.getMaxSeqNoOfUpdatesOrDeletes(),
                500);

        val fragments = assembler.fragment(translogChanges.getTranslogs());
        Assertions.assertEquals(result.translogsList.size(), fragments.stream().mapToInt(x -> x.getTranslogs().size()).sum());
        Assertions.assertEquals(2, fragments.size());
        Assertions.assertEquals(3, fragments.get(0).getTranslogs().size());
        Assertions.assertEquals(2, fragments.get(1).getTranslogs().size());
    }

    @Test
    public void testFourFragmentsAreCreated() throws Exception {
        // each translog when serialized fits in maxSerializedSize only, so four fragments should be created
        TestTranslogs result = getTestTranslogs(4, () -> 50);
        val translogChanges = result.translogChanges;
        TranslogChangesFragmenter assembler = new TranslogChangesFragmenter(
                translogChanges.getIndexName(),
                translogChanges.getShardId(),
                System.currentTimeMillis(),
                translogChanges.getMaxSeqNoOfUpdatesOrDeletes(),
                250);


        val fragments = assembler.fragment(translogChanges.getTranslogs());
        Assertions.assertEquals(4, fragments.size());
        Assertions.assertEquals(result.translogsList.size(), fragments.stream().mapToInt(x -> x.getTranslogs().size()).sum());
    }

    @Test
    public void testBoundaryCase() {
        TestTranslogs result = getTestTranslogs(1, () -> 130);
        TranslogChanges translogChanges = result.translogChanges;
        TranslogChangesFragmenter assembler = new TranslogChangesFragmenter(translogChanges.getIndexName(),
                translogChanges.getShardId(), System.currentTimeMillis(),
                translogChanges.getMaxSeqNoOfUpdatesOrDeletes(), 200);
        Assertions.assertThrows(TranslogPayloadTooLargeException.class, () -> assembler.fragment(translogChanges.getTranslogs()));
    }

    private static TestTranslogs getTestTranslogs(int noOfTranslogs, Supplier<Integer> sizeSupplier)  {
        String indexName = "test";
        int shardId = 3;
        val translogs = IntStream.range(0, noOfTranslogs).mapToObj(i ->
                SerializedTranslog.builder()
                        .translogBytes(RandomStringUtils.random(sizeSupplier.get()))
                        .seqNo(i)
                        .primaryTerm(1)
                        .opType("INDEX")
                        .build()
        ).collect(Collectors.toList());
        TranslogChanges translogChanges = TranslogChanges.builder()
                .indexName(indexName)
                .shardId(shardId)
                .translogs(translogs)
                .connectorSentTimestamp(System.currentTimeMillis())
                .maxSeqNoOfUpdatesOrDeletes(11)
                .build();
        return new TestTranslogs(translogs, translogChanges);
    }


    private static class TestTranslogs {
        public final List<SerializedTranslog> translogsList;
        public final TranslogChanges translogChanges;

        public TestTranslogs(List<SerializedTranslog> translogsList, TranslogChanges translogChanges) {
            this.translogsList = translogsList;
            this.translogChanges = translogChanges;
        }
    }
}