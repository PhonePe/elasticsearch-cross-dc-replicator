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
import lombok.*;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.*;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
@ToString
@JsonIgnoreProperties(ignoreUnknown = true)
public class EsIndexMetadata implements ToXContentObject, Writeable {

    String indexName;
    String indexUUID;
    long mappingVersion;
    long noOfReplicas;
    long noOfShards;
    String state;
    String mapping;
    List<EsAliasMetadata> aliases;
    String settings;
    String mappingType;
    List<EsShardRouting> shardRoutings;

    private static final String INDEXNAME_FIELD = "indexName";
    private static final String INDEXUUID_FIELD = "indexUUID";
    private static final String MAPPING_VERSION_FIELD = "mappingVersion";
    private static final String NO_OF_REPLICAS_FIELD = "noOfReplicas";
    private static final String NO_OF_SHARDS_FIELD = "noOfShards";
    private static final String STATE_FIELD = "state";
    private static final String MAPPING_FIELD = "mapping";
    private static final String ALIASES_FIELD = "aliases";
    private static final String SETTINGS_FIELD = "settings";
    private static final String MAPPING_TYPE_FIELD = "mappingType";
    private static final String SHARD_ROUTINGS_FIELD = "shardRoutings";
    private static final String MAPPING_FIELD_V2 = "mappings";

    public EsIndexMetadata(final StreamInput input) throws IOException {
        this.indexName = input.readString();
        this.indexUUID = input.readString();
        this.mappingVersion = input.readLong();
        this.noOfReplicas = input.readLong();
        this.noOfShards = input.readLong();
        this.state = input.readString();
        this.mapping = input.readOptionalString();
        this.aliases = input.readCollectionAsList(EsAliasMetadata::new);
        this.settings = input.readOptionalString();
        this.mappingType = input.readOptionalString();
        this.shardRoutings = input.readCollectionAsList(EsShardRouting::new);
    }

    @Override
    public void writeTo(final StreamOutput out) throws IOException {
        out.writeString(indexName);
        out.writeString(indexUUID);
        out.writeLong(mappingVersion);
        out.writeLong(noOfReplicas);
        out.writeLong(noOfShards);
        out.writeString(state);
        out.writeOptionalString(mapping);
        out.writeCollection(aliases == null ? Collections.emptyList(): aliases);
        out.writeOptionalString(settings);
        out.writeOptionalString(mappingType);
        out.writeCollection(shardRoutings == null ? Collections.emptyList(): shardRoutings);
    }

    public static final ObjectParser<EsIndexMetadata, Void> PARSER =
            new ObjectParser<>(
                    "esIndexMetadata",
                    false,
                    EsIndexMetadata::new
            );

    static {
        PARSER.declareString(EsIndexMetadata::setIndexName, new ParseField(INDEXNAME_FIELD));
        PARSER.declareStringOrNull(EsIndexMetadata::setIndexUUID, new ParseField(INDEXUUID_FIELD));
        PARSER.declareLong(EsIndexMetadata::setMappingVersion, new ParseField(MAPPING_VERSION_FIELD));
        PARSER.declareLong(EsIndexMetadata::setNoOfReplicas, new ParseField(NO_OF_REPLICAS_FIELD));
        PARSER.declareLong(EsIndexMetadata::setNoOfShards, new ParseField(NO_OF_SHARDS_FIELD));
        PARSER.declareString(EsIndexMetadata::setState, new ParseField(STATE_FIELD));
        PARSER.declareString(EsIndexMetadata::setMapping, new ParseField(MAPPING_FIELD));
        PARSER.declareObjectArrayOrNull(EsIndexMetadata::setAliases, EsAliasMetadata.PARSER, new ParseField(ALIASES_FIELD));
        PARSER.declareStringOrNull(EsIndexMetadata::setSettings, new ParseField(SETTINGS_FIELD));
        PARSER.declareStringOrNull(EsIndexMetadata::setMappingType, new ParseField(MAPPING_TYPE_FIELD));
        PARSER.declareObjectArrayOrNull(EsIndexMetadata::setShardRoutings, EsShardRouting.PARSER,
                new ParseField(SHARD_ROUTINGS_FIELD));
    }

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();
        builder.field(INDEXNAME_FIELD, indexName);
        builder.field(INDEXUUID_FIELD, indexUUID);
        builder.field(MAPPING_VERSION_FIELD, mappingVersion);
        builder.field(NO_OF_REPLICAS_FIELD, noOfReplicas);
        builder.field(NO_OF_SHARDS_FIELD, noOfShards);
        builder.field(STATE_FIELD, state);
        if (settings != null) {
            builder.field(SETTINGS_FIELD, settings);
        }

        if(mapping != null) {
            builder.field(MAPPING_FIELD, mapping);
        }
        if( aliases != null)
            builder.field(ALIASES_FIELD, aliases);
        builder.field(SHARD_ROUTINGS_FIELD, shardRoutings);
        builder.endObject();
        return builder;
    }

    public static EsIndexMetadata fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }

}