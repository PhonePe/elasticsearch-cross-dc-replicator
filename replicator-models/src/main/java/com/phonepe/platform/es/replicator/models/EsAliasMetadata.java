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
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.*;

import java.io.IOException;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
@JsonIgnoreProperties(ignoreUnknown = true)
public class EsAliasMetadata implements ToXContentObject, Writeable {
    String alias;
    String indexRouting;
    String searchRouting;
    Boolean writeIndex;
    Boolean isHidden;

    private static final String ALIAS_FIELD = "alias";
    private static final String INDEX_ROUTING_FIELD = "indexRouting";
    private static final String SEARCH_ROUTING_FIELD = "searchRouting";
    private static final String WRITE_INDEX_FIELD = "writeIndex";
    private static final String IS_HIDDEN_FIELD = "isHidden";

    public EsAliasMetadata(final StreamInput input) throws IOException {
        this.alias = input.readString();
        this.indexRouting = input.readOptionalString();
        this.searchRouting = input.readOptionalString();
        this.writeIndex = input.readOptionalBoolean();
        this.isHidden = input.readOptionalBoolean();
    }

    @Override
    public void writeTo(final StreamOutput out) throws IOException {
        out.writeString(alias);
        out.writeOptionalString(indexRouting);
        out.writeOptionalString(searchRouting);
        out.writeOptionalBoolean(writeIndex);
        out.writeOptionalBoolean(isHidden);
    }

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();

        if(alias != null)
            builder.field(ALIAS_FIELD, alias);

        if(indexRouting != null)
            builder.field(INDEX_ROUTING_FIELD, indexRouting);

        if(searchRouting != null)
            builder.field(SEARCH_ROUTING_FIELD, searchRouting);
        if(writeIndex != null)
            builder.field(WRITE_INDEX_FIELD, writeIndex);

        if(isHidden != null)
            builder.field(IS_HIDDEN_FIELD, isHidden);
        builder.endObject();
        return builder;
    }

    public static final ObjectParser<EsAliasMetadata, Void> PARSER =
            new ObjectParser<>(
                    "esAliasMetadata",
                    false,
                    EsAliasMetadata::new
            );

    static {
        PARSER.declareStringOrNull(EsAliasMetadata::setAlias, new ParseField(ALIAS_FIELD));
        PARSER.declareStringOrNull(EsAliasMetadata::setIndexRouting, new ParseField(INDEX_ROUTING_FIELD));
        PARSER.declareStringOrNull(EsAliasMetadata::setSearchRouting, new ParseField(SEARCH_ROUTING_FIELD));
        PARSER.declareBoolean(EsAliasMetadata::setWriteIndex, new ParseField(WRITE_INDEX_FIELD));
        PARSER.declareBoolean(EsAliasMetadata::setIsHidden, new ParseField(IS_HIDDEN_FIELD));
    }

    public static EsAliasMetadata fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
