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
import org.elasticsearch.action.ActionResponse;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class CreateIndexResponse extends ActionResponse implements ToXContentObject {

    private boolean success;
    private String errorMessage;
    private ErrorCode errorCode;

    private static final String SUCCESS_FIELD = "success";
    private static final String ERROR_MESSAGE_FIELD = "errorMessage";
    private static final String ERROR_CODE_FIELD = "errorCode";

    public CreateIndexResponse(StreamInput in) throws IOException {
        super(in);
        success = in.readBoolean();
    }

    public CreateIndexResponse(boolean acknowledged) {
        this.success = acknowledged;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeBoolean(success);
    }


    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final ToXContent.Params params) throws IOException {
        builder.startObject();
        builder.field(SUCCESS_FIELD, success);
        builder.field(ERROR_MESSAGE_FIELD, errorMessage);
        builder.field(ERROR_CODE_FIELD, errorCode != null ? errorCode.name() : null);
        builder.endObject();
        return builder;
    }

    private static final ObjectParser<CreateIndexResponse, Void> PARSER =
            new ObjectParser<>(
                    "createIndexResponse",
                    false,
                    CreateIndexResponse::new
            );

    static {
        PARSER.declareBoolean(CreateIndexResponse::setSuccess, new ParseField(SUCCESS_FIELD));
        PARSER.declareStringOrNull(CreateIndexResponse::setErrorMessage, new ParseField(ERROR_MESSAGE_FIELD));
        PARSER.declareStringOrNull((x, y) -> {
            if (y != null) x.setErrorCode(ErrorCode.valueOf(y));
        }, new ParseField(ERROR_CODE_FIELD));
    }

    public static CreateIndexResponse fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
