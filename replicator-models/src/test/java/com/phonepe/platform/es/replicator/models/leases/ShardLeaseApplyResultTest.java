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
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.xcontent.LoggingDeprecationHandler;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ShardLeaseApplyResultTest {

    @Test
    void testBuilderAndGetters() {
        ShardLeaseApplyResult result = ShardLeaseApplyResult.builder()
                .indexName("test-index")
                .shardId(2)
                .retainedSequenceNumber(100L)
                .success(true)
                .failureReason(null)
                .build();

        assertEquals("test-index", result.getIndexName());
        assertEquals(2, result.getShardId());
        assertEquals(100L, result.getRetainedSequenceNumber());
        assertTrue(result.isSuccess());
        assertNull(result.getFailureReason());
    }

    @Test
    void testNoArgsConstructorDefaults() {
        ShardLeaseApplyResult result = new ShardLeaseApplyResult();

        assertNull(result.getIndexName());
        assertEquals(0, result.getShardId());
        assertEquals(0L, result.getRetainedSequenceNumber());
        assertFalse(result.isSuccess());
        assertNull(result.getFailureReason());
    }

    @Test
    void testToXContent_SuccessfulResult() throws IOException {
        ShardLeaseApplyResult result = ShardLeaseApplyResult.builder()
                .indexName("my-index")
                .shardId(1)
                .retainedSequenceNumber(42L)
                .success(true)
                .failureReason(null)
                .build();

        String json = toJson(result);

        assertTrue(json.contains("\"indexName\":\"my-index\""));
        assertTrue(json.contains("\"shardId\":1"));
        assertTrue(json.contains("\"retainedSequenceNumber\":42"));
        assertTrue(json.contains("\"success\":true"));
        assertTrue(json.contains("\"failureReason\":null"));
    }

    @Test
    void testToXContent_FailedResult() throws IOException {
        ShardLeaseApplyResult result = ShardLeaseApplyResult.builder()
                .indexName("failed-index")
                .shardId(3)
                .retainedSequenceNumber(0L)
                .success(false)
                .failureReason("shard not found")
                .build();

        String json = toJson(result);

        assertTrue(json.contains("\"success\":false"));
        assertTrue(json.contains("\"failureReason\":\"shard not found\""));
    }

    @Test
    void testXContentRoundTrip_Success() throws IOException {
        ShardLeaseApplyResult original = ShardLeaseApplyResult.builder()
                .indexName("test-index")
                .shardId(0)
                .retainedSequenceNumber(500L)
                .success(true)
                .failureReason(null)
                .build();

        ShardLeaseApplyResult deserialized = xContentRoundTrip(original);

        assertEquals(original.getIndexName(), deserialized.getIndexName());
        assertEquals(original.getShardId(), deserialized.getShardId());
        assertEquals(original.getRetainedSequenceNumber(), deserialized.getRetainedSequenceNumber());
        assertEquals(original.isSuccess(), deserialized.isSuccess());
        assertNull(deserialized.getFailureReason());
    }

    @Test
    void testXContentRoundTrip_Failure() throws IOException {
        ShardLeaseApplyResult original = ShardLeaseApplyResult.builder()
                .indexName("idx")
                .shardId(5)
                .retainedSequenceNumber(99L)
                .success(false)
                .failureReason("lease expired")
                .build();

        ShardLeaseApplyResult deserialized = xContentRoundTrip(original);

        assertEquals(original, deserialized);
        assertEquals("lease expired", deserialized.getFailureReason());
    }

    @Test
    void testStreamRoundTrip_Success() throws IOException {
        ShardLeaseApplyResult original = ShardLeaseApplyResult.builder()
                .indexName("stream-index")
                .shardId(2)
                .retainedSequenceNumber(1000L)
                .success(true)
                .failureReason(null)
                .build();

        ShardLeaseApplyResult deserialized = streamRoundTrip(original);

        assertEquals(original.getIndexName(), deserialized.getIndexName());
        assertEquals(original.getShardId(), deserialized.getShardId());
        assertEquals(original.getRetainedSequenceNumber(), deserialized.getRetainedSequenceNumber());
        assertTrue(deserialized.isSuccess());
        assertNull(deserialized.getFailureReason());
    }

    @Test
    void testStreamRoundTrip_Failure() throws IOException {
        ShardLeaseApplyResult original = ShardLeaseApplyResult.builder()
                .indexName("stream-fail")
                .shardId(7)
                .retainedSequenceNumber(0L)
                .success(false)
                .failureReason("replica unavailable")
                .build();

        ShardLeaseApplyResult deserialized = streamRoundTrip(original);

        assertEquals(original.getIndexName(), deserialized.getIndexName());
        assertEquals(original.getShardId(), deserialized.getShardId());
        assertEquals(original.getRetainedSequenceNumber(), deserialized.getRetainedSequenceNumber());
        assertFalse(deserialized.isSuccess());
        assertEquals("replica unavailable", deserialized.getFailureReason());
    }

    @Test
    void testEquality() {
        ShardLeaseApplyResult r1 = ShardLeaseApplyResult.builder()
                .indexName("idx").shardId(1).retainedSequenceNumber(10L)
                .success(true).failureReason(null).build();
        ShardLeaseApplyResult r2 = ShardLeaseApplyResult.builder()
                .indexName("idx").shardId(1).retainedSequenceNumber(10L)
                .success(true).failureReason(null).build();

        assertEquals(r1, r2);
        assertEquals(r1.hashCode(), r2.hashCode());
    }

    private String toJson(ShardLeaseApplyResult result) throws IOException {
        XContentBuilder builder = XContentFactory.jsonBuilder();
        result.toXContent(builder, ToXContent.EMPTY_PARAMS);
        return Strings.toString(builder);
    }

    private ShardLeaseApplyResult xContentRoundTrip(ShardLeaseApplyResult original) throws IOException {
        XContentBuilder builder = XContentFactory.jsonBuilder();
        original.toXContent(builder, ToXContent.EMPTY_PARAMS);
        BytesReference data = BytesReference.bytes(builder);

        XContent xContent = XContentFactory.xContent(XContentType.JSON);
        XContentParser parser = xContent.createParser(
                new NamedXContentRegistry(ClusterModule.getNamedXWriteables()),
                LoggingDeprecationHandler.INSTANCE,
                data.streamInput());
        return ShardLeaseApplyResult.fromXContent(parser);
    }

    private ShardLeaseApplyResult streamRoundTrip(ShardLeaseApplyResult original) throws IOException {
        BytesStreamOutput output = new BytesStreamOutput();
        original.writeTo(output);

        StreamInput input = output.bytes().streamInput();
        return new ShardLeaseApplyResult(input);
    }
}

