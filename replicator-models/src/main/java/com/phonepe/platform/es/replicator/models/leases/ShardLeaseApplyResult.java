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

package com.phonepe.platform.es.replicator.models.leases;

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
public class ShardLeaseApplyResult implements ToXContentObject, Writeable {
    private String indexName;
    private int shardId;
    private long retainedSequenceNumber;
    private boolean success;
    private String failureReason;


    private static final String INDEX_NAME = "indexName";
    private static final String SHARDID_FIELD = "shardId";
    private static final String RETAINED_SEQUENCE_NUMBER_FIELD = "retainedSequenceNumber";
    private static final String SUCCESS_FIELD = "success";
    private static final String FAILURE_REASON = "failureReason";

    public ShardLeaseApplyResult(final StreamInput in) throws IOException {
        this.indexName = in.readString();
        this.shardId = in.readInt();
        this.retainedSequenceNumber = in.readLong();
        this.success = in.readBoolean();
        this.failureReason = in.readOptionalString();
    }

    @Override
    public void writeTo(final StreamOutput out) throws IOException {
        out.writeString(indexName);
        out.writeInt(shardId);
        out.writeLong(retainedSequenceNumber);
        out.writeBoolean(success);
        out.writeOptionalString(failureReason);
    }

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();
        builder.field(INDEX_NAME, indexName);
        builder.field(SHARDID_FIELD, shardId);
        builder.field(RETAINED_SEQUENCE_NUMBER_FIELD, retainedSequenceNumber);
        builder.field(SUCCESS_FIELD, success);
        builder.field(FAILURE_REASON, failureReason);
        builder.endObject();
        return builder;
    }

    public static final ObjectParser<ShardLeaseApplyResult, Void> PARSER =
            new ObjectParser<>(
                    ShardLeaseApplyResult.class.getSimpleName(),
                    false,
                    ShardLeaseApplyResult::new
            );

    static {
        PARSER.declareString(ShardLeaseApplyResult::setIndexName, new ParseField(INDEX_NAME));
        PARSER.declareInt(ShardLeaseApplyResult::setShardId,  new ParseField(SHARDID_FIELD));
        PARSER.declareLong(ShardLeaseApplyResult::setRetainedSequenceNumber,  new ParseField(RETAINED_SEQUENCE_NUMBER_FIELD));
        PARSER.declareBoolean(ShardLeaseApplyResult::setSuccess,  new ParseField(SUCCESS_FIELD));
        PARSER.declareStringOrNull(ShardLeaseApplyResult::setFailureReason,  new ParseField(FAILURE_REASON));
    }


    public static ShardLeaseApplyResult fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
