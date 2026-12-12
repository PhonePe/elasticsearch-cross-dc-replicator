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
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class StoreLargeTranslogResponse implements ToXContentObject {
    private static final String SUCCESS_FIELD = "success";
    private static final String DOCUMENT_ID_FIELD = "documentId";
    private static final String ERROR_MESSAGE_FIELD = "errorMessage";

    private boolean success;
    private String documentId;
    private String errorMessage;

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field(SUCCESS_FIELD, success);
        if (documentId != null) {
            builder.field(DOCUMENT_ID_FIELD, documentId);
        }
        if (errorMessage != null) {
            builder.field(ERROR_MESSAGE_FIELD, errorMessage);
        }
        builder.endObject();
        return builder;
    }

    private static final ObjectParser<StoreLargeTranslogResponse, Void> PARSER =
            new ObjectParser<>(
                    StoreLargeTranslogResponse.class.getSimpleName(),
                    true,
                    StoreLargeTranslogResponse::new
            );

    static {
        PARSER.declareBoolean(StoreLargeTranslogResponse::setSuccess, new ParseField(SUCCESS_FIELD));
        PARSER.declareStringOrNull(StoreLargeTranslogResponse::setDocumentId, new ParseField(DOCUMENT_ID_FIELD));
        PARSER.declareStringOrNull(StoreLargeTranslogResponse::setErrorMessage, new ParseField(ERROR_MESSAGE_FIELD));
    }

    public static StoreLargeTranslogResponse fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
