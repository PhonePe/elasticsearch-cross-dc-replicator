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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class UpdateSettingsResponseTest {

    @Test
    void testBuilderAndGetters() {
        UpdateSettingsResponse response = UpdateSettingsResponse.builder()
                .success(true)
                .errorMessage(null)
                .errorCode(null)
                .build();

        assertTrue(response.isSuccess());
        assertNull(response.getErrorMessage());
        assertNull(response.getErrorCode());
    }

    @Test
    void testNoArgsConstructorDefaults() {
        UpdateSettingsResponse response = new UpdateSettingsResponse();

        assertFalse(response.isSuccess());
        assertNull(response.getErrorMessage());
        assertNull(response.getErrorCode());
    }

    @Test
    void testToXContent_SuccessResponse() throws IOException {
        UpdateSettingsResponse response = UpdateSettingsResponse.builder()
                .success(true)
                .errorMessage(null)
                .errorCode(null)
                .build();

        String json = toJson(response);

        assertTrue(json.contains("\"success\":true"), "JSON should contain success=true");
        assertTrue(json.contains("\"errorMessage\":null"), "JSON should contain null errorMessage");
        assertTrue(json.contains("\"errorCode\":null"), "JSON should contain null errorCode");
    }

    @Test
    void testToXContent_FailureResponse() throws IOException {
        UpdateSettingsResponse response = UpdateSettingsResponse.builder()
                .success(false)
                .errorMessage("mapping mismatch")
                .errorCode(ErrorCode.MAPPING_UPDATE_REQUIRED)
                .build();

        String json = toJson(response);

        assertTrue(json.contains("\"success\":false"));
        assertTrue(json.contains("\"errorMessage\":\"mapping mismatch\""));
        assertTrue(json.contains("\"errorCode\":\"MAPPING_UPDATE_REQUIRED\""));
    }

    @Test
    void testRoundTrip_Success() throws IOException {
        UpdateSettingsResponse original = UpdateSettingsResponse.builder()
                .success(true)
                .errorMessage(null)
                .errorCode(null)
                .build();

        UpdateSettingsResponse deserialized = roundTrip(original);

        assertTrue(deserialized.isSuccess());
        assertNull(deserialized.getErrorMessage());
        assertNull(deserialized.getErrorCode());
        assertEquals(original, deserialized);
    }

    @Test
    void testRoundTrip_FailureWithErrorMessage() throws IOException {
        UpdateSettingsResponse original = UpdateSettingsResponse.builder()
                .success(false)
                .errorMessage("index does not exist")
                .errorCode(ErrorCode.INDEX_DOES_NOT_EXISTS)
                .build();

        UpdateSettingsResponse deserialized = roundTrip(original);

        assertFalse(deserialized.isSuccess());
        assertEquals("index does not exist", deserialized.getErrorMessage());
        assertEquals(ErrorCode.INDEX_DOES_NOT_EXISTS, deserialized.getErrorCode());
        assertEquals(original, deserialized);
    }

    @Test
    void testRoundTrip_NullErrorCode_IsPreserved() throws IOException {
        UpdateSettingsResponse original = UpdateSettingsResponse.builder()
                .success(false)
                .errorMessage("some error")
                .errorCode(null)
                .build();

        UpdateSettingsResponse deserialized = roundTrip(original);

        assertFalse(deserialized.isSuccess());
        assertEquals("some error", deserialized.getErrorMessage());
        assertNull(deserialized.getErrorCode(), "null errorCode should remain null after round-trip");
    }

    @ParameterizedTest
    @EnumSource(ErrorCode.class)
    void testRoundTrip_AllErrorCodes(ErrorCode errorCode) throws IOException {
        UpdateSettingsResponse original = UpdateSettingsResponse.builder()
                .success(false)
                .errorMessage("error")
                .errorCode(errorCode)
                .build();

        UpdateSettingsResponse deserialized = roundTrip(original);

        assertEquals(errorCode, deserialized.getErrorCode(),
                "ErrorCode " + errorCode + " should survive round-trip");
    }

    @Test
    void testEquality() {
        UpdateSettingsResponse r1 = UpdateSettingsResponse.builder()
                .success(true).errorMessage(null).errorCode(null).build();
        UpdateSettingsResponse r2 = UpdateSettingsResponse.builder()
                .success(true).errorMessage(null).errorCode(null).build();

        assertEquals(r1, r2);
        assertEquals(r1.hashCode(), r2.hashCode());
    }

    @Test
    void testInequality_DifferentSuccess() {
        UpdateSettingsResponse r1 = UpdateSettingsResponse.builder().success(true).build();
        UpdateSettingsResponse r2 = UpdateSettingsResponse.builder().success(false).build();

        assertNotEquals(r1, r2);
    }

    @Test
    void testInequality_DifferentErrorCode() {
        UpdateSettingsResponse r1 = UpdateSettingsResponse.builder()
                .success(false).errorCode(ErrorCode.UNKNOWN).build();
        UpdateSettingsResponse r2 = UpdateSettingsResponse.builder()
                .success(false).errorCode(ErrorCode.INDEX_DOES_NOT_EXISTS).build();

        assertNotEquals(r1, r2);
    }

    private String toJson(UpdateSettingsResponse response) throws IOException {
        XContentBuilder builder = XContentFactory.jsonBuilder();
        response.toXContent(builder, ToXContent.EMPTY_PARAMS);
        return Strings.toString(builder);
    }

    private UpdateSettingsResponse roundTrip(UpdateSettingsResponse original) throws IOException {
        XContentBuilder builder = XContentFactory.jsonBuilder();
        original.toXContent(builder, ToXContent.EMPTY_PARAMS);
        BytesReference data = BytesReference.bytes(builder);

        XContent xContent = XContentFactory.xContent(XContentType.JSON);
        XContentParser parser = xContent.createParser(
                new NamedXContentRegistry(ClusterModule.getNamedXWriteables()),
                LoggingDeprecationHandler.INSTANCE,
                data.streamInput());
        return UpdateSettingsResponse.fromXContent(parser);
    }
}

