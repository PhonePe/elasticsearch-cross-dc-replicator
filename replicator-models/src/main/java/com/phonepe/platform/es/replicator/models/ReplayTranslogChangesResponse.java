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

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.xcontent.*;

import java.io.IOException;

@AllArgsConstructor
@NoArgsConstructor
@Builder
@Data
public class ReplayTranslogChangesResponse implements ToXContentObject {
    private static final String SUCCESS_FIELD = "success";
    private static final String ERROR_MESSAGE_FIELD = "errorMessage";
    private static final String ERROR_CODE_FIELD = "errorCode";
    private static final String SEQUENCE_FIELD = "sequence";
    private static final String LAST_KNOWN_LOCAL_CHECKPOINT = "lastKnownLocalCheckpoint";
    private static final String LAST_KNOWN_GLOBAL_CHECKPOINT = "lastKnownGlobalCheckpoint";

    boolean success;
    String errorMessage;
    ErrorCode errorCode;
    long sequence; // max sequence number
    long lastKnownLocalCheckpoint;
    long lastKnownGlobalCheckpoint;

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();
        builder.field(SUCCESS_FIELD, success);
        builder.field(ERROR_MESSAGE_FIELD, errorMessage);
        builder.field(ERROR_CODE_FIELD, errorCode);
        builder.field(SEQUENCE_FIELD, sequence);
        builder.field(LAST_KNOWN_LOCAL_CHECKPOINT, lastKnownLocalCheckpoint);
        builder.field(LAST_KNOWN_GLOBAL_CHECKPOINT, lastKnownGlobalCheckpoint);
        builder.endObject();
        return builder;
    }

    private static final ObjectParser<ReplayTranslogChangesResponse, Void> PARSER =
            new ObjectParser<>(
                    "applytranslogresponse",
                    false,
                    ReplayTranslogChangesResponse::new
            );

    static {
        PARSER.declareBoolean(ReplayTranslogChangesResponse::setSuccess, new ParseField(SUCCESS_FIELD));
        PARSER.declareStringOrNull(ReplayTranslogChangesResponse::setErrorMessage, new ParseField(ERROR_MESSAGE_FIELD));
        PARSER.declareStringOrNull((x, y) -> {
            if (y != null) x.setErrorCode(ErrorCode.valueOf(y));
        }, new ParseField(ERROR_CODE_FIELD));
        PARSER.declareLong(ReplayTranslogChangesResponse::setSequence, new ParseField(SEQUENCE_FIELD));
        PARSER.declareLong(ReplayTranslogChangesResponse::setLastKnownLocalCheckpoint, new ParseField(LAST_KNOWN_LOCAL_CHECKPOINT));
        PARSER.declareLong(ReplayTranslogChangesResponse::setLastKnownGlobalCheckpoint, new ParseField(LAST_KNOWN_GLOBAL_CHECKPOINT));
    }

    public static ReplayTranslogChangesResponse fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}

