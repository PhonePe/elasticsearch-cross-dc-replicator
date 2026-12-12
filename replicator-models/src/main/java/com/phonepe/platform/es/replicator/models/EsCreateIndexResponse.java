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

import lombok.*;
import org.elasticsearch.xcontent.*;

import java.io.IOException;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
@ToString
public class EsCreateIndexResponse implements ToXContentObject {

    private boolean success;

    private static final String SUCCESS_FIELD = "success";

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();
        builder.field(SUCCESS_FIELD, success);
        builder.endObject();
        return builder;
    }

    private static final ObjectParser<EsCreateIndexResponse, Void> PARSER =
            new ObjectParser<>(
                    EsCreateIndexResponse.class.getSimpleName(),
                    true,
                    EsCreateIndexResponse::new
            );

    static {
        PARSER.declareBoolean(EsCreateIndexResponse::setSuccess,  new ParseField(SUCCESS_FIELD));
    }

    public static EsCreateIndexResponse fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
