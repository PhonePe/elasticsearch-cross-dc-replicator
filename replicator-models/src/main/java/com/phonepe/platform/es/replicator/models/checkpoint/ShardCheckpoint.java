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

package com.phonepe.platform.es.replicator.models.checkpoint;

import lombok.*;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.*;

import java.io.IOException;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class ShardCheckpoint implements ToXContentObject, Writeable {
    private String indexName;
    private String indexUUID;
    private int shardId;
    private long lastSyncedGlobalCheckpoint;
    private long localCheckpoint;
    private long maxSeqNoOfUpdatesOrDeletes;
    private long operationPrimaryTerm;
    private long minRetainedSeqNo;

    private static final String INDEX_NAME = "indexName";
    private static final String INDEX_UUID = "indexUUID";
    private static final String SHARDID_FIELD = "shardId";
    private static final String LAST_SYNCED_GLOBAL_CHECKPOINT_FIELD = "lastSyncedGlobalCheckpoint";
    private static final String LOCAL_CHECKPOINT_FIELD = "localCheckpoint";
    private static final String MAX_SEQ_NO_OF_UPDATES_OR_DELETES_FIELD = "maxSeqNoOfUpdatesOrDeletes";
    private static final String OPERATION_PRIMARY_TERM_FIELD = "operationPrimaryTerm";
    private static final String MIN_RETAINED_SEQNO_FIELD = "minRetainedSeqNo";

    public ShardCheckpoint(final StreamInput in) throws IOException {
        this.indexName = in.readString();
        this.indexUUID = in.readString();
        this.shardId = in.readInt();
        this.lastSyncedGlobalCheckpoint = in.readLong();
        this.localCheckpoint = in.readLong();
        this.maxSeqNoOfUpdatesOrDeletes = in.readLong();
        this.operationPrimaryTerm = in.readLong();
        this.minRetainedSeqNo = in.readLong();
    }

    @Override
    public void writeTo(final StreamOutput out) throws IOException {
        out.writeString(indexName);
        out.writeString(indexUUID);
        out.writeInt(shardId);
        out.writeLong(lastSyncedGlobalCheckpoint);
        out.writeLong(localCheckpoint);
        out.writeLong(maxSeqNoOfUpdatesOrDeletes);
        out.writeLong(operationPrimaryTerm);
        out.writeLong(minRetainedSeqNo);
    }

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();
        builder.field(INDEX_NAME, indexName);
        builder.field(INDEX_UUID, indexUUID);
        builder.field(SHARDID_FIELD, shardId);
        builder.field(LAST_SYNCED_GLOBAL_CHECKPOINT_FIELD, lastSyncedGlobalCheckpoint);
        builder.field(LOCAL_CHECKPOINT_FIELD, localCheckpoint);
        builder.field(MAX_SEQ_NO_OF_UPDATES_OR_DELETES_FIELD, maxSeqNoOfUpdatesOrDeletes);
        builder.field(OPERATION_PRIMARY_TERM_FIELD, operationPrimaryTerm);
        builder.field(MIN_RETAINED_SEQNO_FIELD, minRetainedSeqNo);
        builder.endObject();
        return builder;
    }

    public static final ObjectParser<ShardCheckpoint, Void> PARSER =
            new ObjectParser<>(
                    ShardCheckpoint.class.getSimpleName(),
                    false,
                    ShardCheckpoint::new
            );

    static {
        PARSER.declareString(ShardCheckpoint::setIndexName, new ParseField(INDEX_NAME));
        PARSER.declareString(ShardCheckpoint::setIndexUUID, new ParseField(INDEX_UUID));
        PARSER.declareInt(ShardCheckpoint::setShardId,  new ParseField(SHARDID_FIELD));
        PARSER.declareLong(ShardCheckpoint::setLastSyncedGlobalCheckpoint,  new ParseField(LAST_SYNCED_GLOBAL_CHECKPOINT_FIELD));
        PARSER.declareLong(ShardCheckpoint::setLocalCheckpoint,  new ParseField(LOCAL_CHECKPOINT_FIELD));
        PARSER.declareLong(ShardCheckpoint::setMaxSeqNoOfUpdatesOrDeletes,  new ParseField(MAX_SEQ_NO_OF_UPDATES_OR_DELETES_FIELD));
        PARSER.declareLong(ShardCheckpoint::setOperationPrimaryTerm,  new ParseField(OPERATION_PRIMARY_TERM_FIELD));
        PARSER.declareLong(ShardCheckpoint::setMinRetainedSeqNo,  new ParseField(MIN_RETAINED_SEQNO_FIELD));
    }


    public static ShardCheckpoint fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }


}
