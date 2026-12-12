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

package com.phonepe.platform.es.replicator.models;

import org.elasticsearch.cluster.ClusterModule;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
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

class SettingsUpdateResponseTest {

    @Test
    void testBuilderAndGetters() {
        SettingsUpdateResponse response = SettingsUpdateResponse.builder()
                .indexName("test-index")
                .acknowledged(true)
                .build();

        assertEquals("test-index", response.getIndexName());
        assertTrue(response.isAcknowledged());
    }

    @Test
    void testNoArgsConstructorDefaults() {
        SettingsUpdateResponse response = new SettingsUpdateResponse();

        assertNull(response.getIndexName());
        assertFalse(response.isAcknowledged());
    }

    @Test
    void testToXContent_ContainsExpectedFields() throws IOException {
        SettingsUpdateResponse response = SettingsUpdateResponse.builder()
                .indexName("my-index")
                .acknowledged(true)
                .build();

        XContentBuilder builder = XContentFactory.jsonBuilder();
        response.toXContent(builder, ToXContent.EMPTY_PARAMS);
        String json = Strings.toString(builder);

        assertTrue(json.contains("\"indexName\":\"my-index\""), "JSON should contain indexName");
        assertTrue(json.contains("\"acknowledged\":true"), "JSON should contain acknowledged");
    }

    @Test
    void testToXContent_WithNullIndexName() throws IOException {
        SettingsUpdateResponse response = SettingsUpdateResponse.builder()
                .indexName(null)
                .acknowledged(false)
                .build();

        XContentBuilder builder = XContentFactory.jsonBuilder();
        response.toXContent(builder, ToXContent.EMPTY_PARAMS);
        String json = Strings.toString(builder);

        assertTrue(json.contains("\"acknowledged\":false"), "JSON should contain acknowledged=false");
    }

    @Test
    void testRoundTrip_Acknowledged() throws IOException {
        SettingsUpdateResponse original = SettingsUpdateResponse.builder()
                .indexName("test-index")
                .acknowledged(true)
                .build();

        SettingsUpdateResponse deserialized = roundTrip(original);

        assertEquals(original.getIndexName(), deserialized.getIndexName());
        assertEquals(original.isAcknowledged(), deserialized.isAcknowledged());
        assertEquals(original, deserialized);
    }

    @Test
    void testRoundTrip_NotAcknowledged() throws IOException {
        SettingsUpdateResponse original = SettingsUpdateResponse.builder()
                .indexName("another-index")
                .acknowledged(false)
                .build();

        SettingsUpdateResponse deserialized = roundTrip(original);

        assertEquals("another-index", deserialized.getIndexName());
        assertFalse(deserialized.isAcknowledged());
        assertEquals(original, deserialized);
    }

    @Test
    void testRoundTrip_NullIndexName() throws IOException {
        SettingsUpdateResponse original = SettingsUpdateResponse.builder()
                .indexName(null)
                .acknowledged(true)
                .build();

        SettingsUpdateResponse deserialized = roundTrip(original);

        assertNull(deserialized.getIndexName());
        assertTrue(deserialized.isAcknowledged());
    }

    @Test
    void testEquality() {
        SettingsUpdateResponse r1 = SettingsUpdateResponse.builder()
                .indexName("idx").acknowledged(true).build();
        SettingsUpdateResponse r2 = SettingsUpdateResponse.builder()
                .indexName("idx").acknowledged(true).build();

        assertEquals(r1, r2);
        assertEquals(r1.hashCode(), r2.hashCode());
    }

    private SettingsUpdateResponse roundTrip(SettingsUpdateResponse original) throws IOException {
        XContentBuilder builder = XContentFactory.jsonBuilder();
        original.toXContent(builder, ToXContent.EMPTY_PARAMS);
        BytesReference data = BytesReference.bytes(builder);

        XContent xContent = XContentFactory.xContent(XContentType.JSON);
        XContentParser parser = xContent.createParser(
                new NamedXContentRegistry(ClusterModule.getNamedXWriteables()),
                LoggingDeprecationHandler.INSTANCE,
                data.streamInput());
        return SettingsUpdateResponse.fromXContent(parser);
    }
}

