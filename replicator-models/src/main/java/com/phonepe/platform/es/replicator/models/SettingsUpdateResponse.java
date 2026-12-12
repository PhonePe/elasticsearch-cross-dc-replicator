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

import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;

@AllArgsConstructor
@NoArgsConstructor(access = AccessLevel.PUBLIC)
@Builder
@Data
public class SettingsUpdateResponse implements ToXContentObject {

    private String indexName;
    private boolean acknowledged;

    private static final String INDEX_NAME_FIELD = "indexName";
    private static final String ACKNOWLEDGED_FIELD = "acknowledged";

    public SettingsUpdateResponse(StreamInput in) throws IOException {
        indexName = in.readString();
        acknowledged = in.readBoolean();
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field(INDEX_NAME_FIELD, indexName);
        builder.field(ACKNOWLEDGED_FIELD, acknowledged);
        builder.endObject();
        return builder;
    }

    public static final ObjectParser<SettingsUpdateResponse, Void> PARSER =
            new ObjectParser<>(
                    "SettingUpdateResponse",
                    false,
                    SettingsUpdateResponse::new
            );

    static {
        PARSER.declareBoolean(SettingsUpdateResponse::setAcknowledged, new ParseField(ACKNOWLEDGED_FIELD));
        PARSER.declareStringOrNull(SettingsUpdateResponse::setIndexName, new ParseField(INDEX_NAME_FIELD));
    }

    public static SettingsUpdateResponse fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
