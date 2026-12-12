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

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.IOException;
import java.util.Map;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.ToString;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
@ToString
@JsonIgnoreProperties(ignoreUnknown = true)
public class EsCreateIndexRequest implements Writeable, Writeable.Reader<EsCreateIndexRequest>, ToXContentObject {

    private String indexName;
    private Map<String, Object> settings;

    private static final String INDEX_NAME = "indexName";
    private static final String SETTINGS_FIELD = "settings";


    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(indexName);
        out.writeMap(settings, StreamOutput::writeString, StreamOutput::writeGenericValue);
    }

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();
        builder.field(INDEX_NAME, indexName);

        builder.startObject(SETTINGS_FIELD);
        for (Map.Entry<String, Object> indexEntry : settings.entrySet()) {
            builder.field(indexEntry.getKey(), indexEntry.getValue());
        }
        builder.endObject();

        builder.endObject();
        return builder;
    }

    private static final ObjectParser<EsCreateIndexRequest, Void> PARSER =
            new ObjectParser<>(
                    "createIndexRequest",
                    true,
                    EsCreateIndexRequest::new
            );

    static {
        PARSER.declareString(EsCreateIndexRequest::setIndexName, new ParseField(INDEX_NAME));
        PARSER.declareObject(EsCreateIndexRequest::setSettings, (p, c) -> p.map(), new ParseField(SETTINGS_FIELD));
    }

    public static EsCreateIndexRequest fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }

    @Override
    public EsCreateIndexRequest read(StreamInput in) throws IOException {
        this.indexName = in.readString();
        this.settings = in.readMap(StreamInput::readString, StreamInput::readGenericValue);
        return this;
    }
}
