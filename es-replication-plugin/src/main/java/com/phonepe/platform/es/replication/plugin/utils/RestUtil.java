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

package com.phonepe.platform.es.replication.plugin.utils;

import com.phonepe.platform.es.replication.plugin.exceptions.TranslogReadException;
import com.phonepe.platform.es.replicator.models.SerializedTranslog;
import lombok.experimental.UtilityClass;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.TransportVersions;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.ByteBufferStreamInput;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.rest.RestChannel;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.rest.RestResponse;
import org.elasticsearch.rest.RestStatus;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Base64;

@UtilityClass
@Slf4j
public class RestUtil {

    public static final String X_REPLICATION_HEADER_PREFIX = "X-Replication-";

    public static RestResponse ok(ToXContentObject responseObject) throws IOException {
        return new RestResponse(RestStatus.OK,
                responseObject.toXContent(XContentFactory.jsonBuilder(), ToXContent.EMPTY_PARAMS));
    }

    public static RestResponse internalServerError(ToXContentObject responseObject) throws IOException {
        return new RestResponse(RestStatus.INTERNAL_SERVER_ERROR,
                responseObject.toXContent(XContentFactory.jsonBuilder(), ToXContent.EMPTY_PARAMS));
    }

    public static Translog.Operation deserializeTranslog(final SerializedTranslog translog) {
        try {
            log.debug("Deserializing translog with seqNo: {}, opType: {}", translog.getSeqNo(), translog.getOpType());
            final byte[] decodedBytes = Base64.getDecoder().decode(translog.getTranslogBytes());
            final BytesArray bytesArray = new BytesArray(decodedBytes);
            return readTranslogInputStream(bytesArray);
        } catch (final Exception e) {
            log.error("Error deserializing translog with seqNo: {}, opType: {}. Exception: {}", translog.getSeqNo(), translog.getOpType(), e.getMessage());
            throw new TranslogReadException("Error reading translogs", e);
        }
    }

    private Translog.Operation readTranslogInputStream(final BytesArray bytesArray) throws IOException {
        try(final StreamInput streamInput = new ByteBufferStreamInput(ByteBuffer.wrap(bytesArray.array()))) {
            return Translog.Operation.readOperation(streamInput);
        }
    }

    public static SerializedTranslog serializeTranslog(final Translog.Operation change, final boolean legacyTranslogSupportEnabled) {
        log.debug("Translog seqNo: {}, primaryTerm: {}, OpType: {}", change.seqNo(), change.primaryTerm(), change.opType());
        try (final BytesStreamOutput streamOutput = new BytesStreamOutput()) {

            if (legacyTranslogSupportEnabled) {
                streamOutput.setTransportVersion(TransportVersions.MINIMUM_COMPATIBLE);
            }
            change.writeTo(streamOutput);
            byte[] exactBytes = BytesReference.toBytes(streamOutput.bytes());
            return SerializedTranslog.builder()
                    .translogBytes(Base64.getEncoder().encodeToString(exactBytes))
                    .opType(change.opType().name())
                    .seqNo(change.seqNo())
                    .build();
        } catch (Exception e) {
            log.error("Error serializing translog with seqNo: {}, OpType: {}. Exception: {}", change.seqNo(), change.opType(), e.getMessage());
            throw new ElasticsearchException(e);
        }
    }

    public static void sendSafeResponse(RestChannel channel, ToXContentObject response, RestStatus status) {
        try {
            XContentBuilder builder = XContentFactory.jsonBuilder();
            response.toXContent(builder, ToXContent.EMPTY_PARAMS);
            channel.sendResponse(new RestResponse(status, builder));
        } catch (Exception ex) {
            log.error("Failed to send error response", ex);
            channel.sendResponse(new RestResponse(RestStatus.INTERNAL_SERVER_ERROR, "Error processing request: " + ex.getMessage()));
        }
    }
}
