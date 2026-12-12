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

package com.phonepe.platform.es.replicator.models.leases;

import org.elasticsearch.cluster.ClusterModule;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.xcontent.LoggingDeprecationHandler;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AddOrRenewLatestShardRetentionLeaseSequenceResultTest {

    @Test
    void testBuilderAndGetters() {
        List<ShardLeaseApplyResult> shardResults = Collections.singletonList(buildShardResult("index-1", 0, 100L, true, null));

        AddOrRenewLatestShardRetentionLeaseSequenceResult result =
                AddOrRenewLatestShardRetentionLeaseSequenceResult.builder()
                        .result(shardResults)
                        .build();

        assertNotNull(result.getResult());
        assertEquals(1, result.getResult().size());
        assertEquals("index-1", result.getResult().get(0).getIndexName());
    }

    @Test
    void testNoArgsConstructorDefaults() {
        AddOrRenewLatestShardRetentionLeaseSequenceResult result =
                new AddOrRenewLatestShardRetentionLeaseSequenceResult();
        assertNull(result.getResult());
    }

    @Test
    void testToXContentContainsResultField() throws IOException {
        AddOrRenewLatestShardRetentionLeaseSequenceResult result =
                AddOrRenewLatestShardRetentionLeaseSequenceResult.builder()
                        .result(Collections.singletonList(
                                buildShardResult("index-1", 0, 42L, true, null)))
                        .build();

        XContentBuilder builder = XContentFactory.jsonBuilder();
        result.toXContent(builder, ToXContent.EMPTY_PARAMS);
        String json = Strings.toString(builder);

        assertTrue(json.contains("\"result\""), "JSON should contain result field");
        assertTrue(json.contains("\"indexName\":\"index-1\""), "JSON should contain indexName");
        assertTrue(json.contains("\"shardId\":0"), "JSON should contain shardId");
        assertTrue(json.contains("\"retainedSequenceNumber\":42"), "JSON should contain retainedSequenceNumber");
        assertTrue(json.contains("\"success\":true"), "JSON should contain success");
    }

    @Test
    void testToXContentWithEmptyResultList() throws IOException {
        AddOrRenewLatestShardRetentionLeaseSequenceResult result =
                AddOrRenewLatestShardRetentionLeaseSequenceResult.builder()
                        .result(Collections.emptyList())
                        .build();

        XContentBuilder builder = XContentFactory.jsonBuilder();
        result.toXContent(builder, ToXContent.EMPTY_PARAMS);
        String json = Strings.toString(builder);

        assertTrue(json.contains("\"result\":[]"), "JSON should contain empty result array");
    }

    @Test
    void testToXContentWithFailureReason() throws IOException {
        AddOrRenewLatestShardRetentionLeaseSequenceResult result =
                AddOrRenewLatestShardRetentionLeaseSequenceResult.builder()
                        .result(Collections.singletonList(
                                buildShardResult("index-2", 1, 0L, false, "shard not found")))
                        .build();

        XContentBuilder builder = XContentFactory.jsonBuilder();
        result.toXContent(builder, ToXContent.EMPTY_PARAMS);
        String json = Strings.toString(builder);

        assertTrue(json.contains("\"success\":false"), "JSON should contain success=false");
        assertTrue(json.contains("\"failureReason\":\"shard not found\""), "JSON should contain failureReason");
    }

    @Test
    void testRoundTripSingleSuccessfulShard() throws IOException {
        AddOrRenewLatestShardRetentionLeaseSequenceResult original =
                AddOrRenewLatestShardRetentionLeaseSequenceResult.builder()
                        .result(Collections.singletonList(
                                buildShardResult("index-1", 0, 100L, true, null)))
                        .build();

        AddOrRenewLatestShardRetentionLeaseSequenceResult deserialized = roundTrip(original);

        assertEquals(1, deserialized.getResult().size());
        ShardLeaseApplyResult shard = deserialized.getResult().get(0);
        assertEquals("index-1", shard.getIndexName());
        assertEquals(0, shard.getShardId());
        assertEquals(100L, shard.getRetainedSequenceNumber());
        assertTrue(shard.isSuccess());
        assertNull(shard.getFailureReason());
    }

    @Test
    void testRoundTripMultipleShards() throws IOException {
        AddOrRenewLatestShardRetentionLeaseSequenceResult original =
                AddOrRenewLatestShardRetentionLeaseSequenceResult.builder()
                        .result(Arrays.asList(
                                buildShardResult("index-1", 0, 10L, true, null),
                                buildShardResult("index-1", 1, 20L, false, "replica unavailable"),
                                buildShardResult("index-2", 0, 30L, true, null)))
                        .build();

        AddOrRenewLatestShardRetentionLeaseSequenceResult deserialized = roundTrip(original);

        assertEquals(3, deserialized.getResult().size());

        assertEquals("index-1", deserialized.getResult().get(0).getIndexName());
        assertEquals(0, deserialized.getResult().get(0).getShardId());
        assertTrue(deserialized.getResult().get(0).isSuccess());

        assertEquals(1, deserialized.getResult().get(1).getShardId());
        assertEquals("replica unavailable", deserialized.getResult().get(1).getFailureReason());

        assertEquals("index-2", deserialized.getResult().get(2).getIndexName());
        assertEquals(30L, deserialized.getResult().get(2).getRetainedSequenceNumber());
    }

    @Test
    void testRoundTripEmptyResultList() throws IOException {
        AddOrRenewLatestShardRetentionLeaseSequenceResult original =
                AddOrRenewLatestShardRetentionLeaseSequenceResult.builder()
                        .result(Collections.emptyList())
                        .build();

        AddOrRenewLatestShardRetentionLeaseSequenceResult deserialized = roundTrip(original);

        assertNotNull(deserialized.getResult());
        assertTrue(deserialized.getResult().isEmpty());
    }

    @Test
    void testRoundTripWithFailedShard() throws IOException {
        AddOrRenewLatestShardRetentionLeaseSequenceResult original =
                AddOrRenewLatestShardRetentionLeaseSequenceResult.builder()
                        .result(Collections.singletonList(
                                buildShardResult("index-3", 2, 0L, false, "lease expired")))
                        .build();

        AddOrRenewLatestShardRetentionLeaseSequenceResult deserialized = roundTrip(original);

        ShardLeaseApplyResult shard = deserialized.getResult().get(0);
        assertEquals("index-3", shard.getIndexName());
        assertEquals(2, shard.getShardId());
        assertEquals(0L, shard.getRetainedSequenceNumber());
        assertFalse(shard.isSuccess());
        assertEquals("lease expired", shard.getFailureReason());
    }

    @Test
    void testEqualityWithSameContent() {
        List<ShardLeaseApplyResult> shards = Collections.singletonList(
                buildShardResult("index-1", 0, 100L, true, null));

        AddOrRenewLatestShardRetentionLeaseSequenceResult r1 =
                AddOrRenewLatestShardRetentionLeaseSequenceResult.builder().result(shards).build();
        AddOrRenewLatestShardRetentionLeaseSequenceResult r2 =
                AddOrRenewLatestShardRetentionLeaseSequenceResult.builder().result(shards).build();

        assertEquals(r1, r2);
        assertEquals(r1.hashCode(), r2.hashCode());
    }

    private ShardLeaseApplyResult buildShardResult(String indexName, int shardId,
                                                    long retainedSeqNo, boolean success,
                                                    String failureReason) {
        return ShardLeaseApplyResult.builder()
                .indexName(indexName)
                .shardId(shardId)
                .retainedSequenceNumber(retainedSeqNo)
                .success(success)
                .failureReason(failureReason)
                .build();
    }

    private AddOrRenewLatestShardRetentionLeaseSequenceResult roundTrip(
            AddOrRenewLatestShardRetentionLeaseSequenceResult original) throws IOException {
        XContentBuilder builder = XContentFactory.jsonBuilder();
        original.toXContent(builder, ToXContent.EMPTY_PARAMS);
        BytesReference data = BytesReference.bytes(builder);

        XContentParser parser = XContentFactory
                .xContent(XContentType.JSON)
                .createParser(new NamedXContentRegistry(ClusterModule.getNamedXWriteables()),
                        LoggingDeprecationHandler.INSTANCE,
                        data.streamInput());
        return AddOrRenewLatestShardRetentionLeaseSequenceResult.fromXContent(parser);
    }
}

