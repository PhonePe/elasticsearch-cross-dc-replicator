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
import lombok.extern.jackson.Jacksonized;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.*;

import java.io.IOException;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Jacksonized
@JsonIgnoreProperties(ignoreUnknown = true)
@Builder
public class EsShardRouting implements ToXContentObject, Writeable {
    private String state;
    private boolean primary;
    private String nodeId;
    private int shardId;

    private String indexName;

    private boolean active ;

    private boolean assignedToNode;

    private static final String STATE_FIELD = "state";
    private static final String PRIMARY_FIELD = "primary";
    private static final String NODE_ID_FIELD = "nodeId";
    private static final String SHARD_ID_FIELD = "shardId";
    private static final String INDEX_NAME_FIELD = "indexName";
    private static final String ACTIVE_FIELD = "active";
    private static final String ASSIGNED_TO_NODE = "assignedToNode";

    public EsShardRouting(final StreamInput input) throws IOException {
        this.state = input.readString();
        this.primary = input.readBoolean();
        this.nodeId = input.readOptionalString();
        this.shardId = input.readInt();
        this.indexName = input.readString();
        this.active = input.readBoolean();
        this.assignedToNode = input.readBoolean();
    }

    @Override
    public void writeTo(final StreamOutput out) throws IOException {
        out.writeString(state);
        out.writeBoolean(primary);
        out.writeOptionalString(nodeId);
        out.writeInt(shardId);
        out.writeString(indexName);
        out.writeBoolean(active);
        out.writeBoolean(assignedToNode);
    }

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();
        builder.field(STATE_FIELD, state);
        builder.field(PRIMARY_FIELD, primary);
        builder.field(NODE_ID_FIELD, nodeId);
        builder.field(SHARD_ID_FIELD, shardId);
        builder.field(INDEX_NAME_FIELD, indexName);
        builder.field(ACTIVE_FIELD, active);
        builder.field(ASSIGNED_TO_NODE, assignedToNode);
        builder.endObject();
        return builder;
    }

    public static final ObjectParser<EsShardRouting, Void> PARSER =
            new ObjectParser<>(
                    "esShardRouting",
                    false,
                    EsShardRouting::new
            );

    static {
        PARSER.declareString(EsShardRouting::setState, new ParseField(STATE_FIELD));
        PARSER.declareBoolean(EsShardRouting::setPrimary, new ParseField(PRIMARY_FIELD));
        PARSER.declareStringOrNull(EsShardRouting::setNodeId, new ParseField(NODE_ID_FIELD));
        PARSER.declareInt(EsShardRouting::setShardId, new ParseField(SHARD_ID_FIELD));
        PARSER.declareStringOrNull(EsShardRouting::setIndexName, new ParseField(INDEX_NAME_FIELD));
        PARSER.declareBoolean(EsShardRouting::setActive, new ParseField(ACTIVE_FIELD));
        PARSER.declareBoolean(EsShardRouting::setAssignedToNode, new ParseField(ASSIGNED_TO_NODE));
    }
    public static EsShardRouting fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }

    public ShardId getEsShardId() {
        return ShardId.of(indexName, shardId);
    }
}
