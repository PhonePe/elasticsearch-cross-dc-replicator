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

import java.io.IOException;
import java.util.Map;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.extern.jackson.Jacksonized;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

@Data
@Slf4j
@NoArgsConstructor
@Jacksonized
public class UpdateSettingRequest implements Writeable, Writeable.Reader<UpdateSettingRequest>, ToXContentObject {

    private Map<String, Object> settings;
    private String indexNamePattern;
    private static final String INDEX_NAME_PATTERN = "indexNamePattern";
    private static final String SETTINGS_FIELD = "settings";

    @Override
    public void writeTo(final StreamOutput out) throws IOException {
        out.writeString(indexNamePattern);
        out.writeMap(settings, StreamOutput::writeString, StreamOutput::writeGenericValue);
    }

    public UpdateSettingRequest(String indexNamePattern,
                                Map<String, Object> settings) {
        this.indexNamePattern = indexNamePattern;
        this.settings = settings;
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();

        builder.field(INDEX_NAME_PATTERN, indexNamePattern);

        builder.startObject(SETTINGS_FIELD);
        for (Map.Entry<String, Object> indexEntry : settings.entrySet()) {
            builder.field(indexEntry.getKey(), indexEntry.getValue());
        }
        builder.endObject();

        builder.endObject();
        return builder;
    }

    private static final ObjectParser<UpdateSettingRequest, Void> PARSER =
            new ObjectParser<>(
                    "updateSettingRequests",
                    false,
                    UpdateSettingRequest::new
            );

    static {
        PARSER.declareString(UpdateSettingRequest::setIndexNamePattern, new ParseField(INDEX_NAME_PATTERN));
        PARSER.declareObject(UpdateSettingRequest::setSettings, (p, c) -> p.map(), new ParseField(SETTINGS_FIELD));
    }
    
    public static UpdateSettingRequest fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }

    @Override
    public UpdateSettingRequest read(StreamInput in) throws IOException {
        this.setIndexNamePattern(in.readString());
        this.setSettings(in.readMap(StreamInput::readString, StreamInput::readGenericValue));
        return this;
    }
}
