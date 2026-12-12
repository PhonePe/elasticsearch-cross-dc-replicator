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

package com.phonepe.platform.es.replication.plugin.actions.leases;

import com.phonepe.platform.es.replicator.models.leases.ShardLeaseApplyResult;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.action.support.DefaultShardOperationFailedException;
import org.elasticsearch.action.support.broadcast.BroadcastResponse;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.*;

import java.io.IOException;
import java.util.List;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class RetainLatestCheckpointsResponse extends BroadcastResponse implements ToXContentFragment, Writeable {
    private List<ShardLeaseApplyResult> leaseApplyResults;

    public static final String TOTAL_SHARDS = "totalShards";
    public static final String SUCCESSFUL_SHARDS = "successfulShards";
    public static final String FAILED_SHARDS = "failedShards";
    public static final String SHARD_FAILURES = "shardFailures";
    public static final String LEASE_APPLY_RESULTS_FIELD = "leaseApplyResults";

    @Builder
    public RetainLatestCheckpointsResponse(
            int totalShards,
            int successfulShards,
            int failedShards,
            List<DefaultShardOperationFailedException> shardFailures,
            List<ShardLeaseApplyResult> leaseApplyResults) {
        super(totalShards, successfulShards, failedShards, shardFailures);
        this.leaseApplyResults = leaseApplyResults;
    }

    public RetainLatestCheckpointsResponse(StreamInput in) throws IOException {
        super(in);
        this.leaseApplyResults = in.readList(ShardLeaseApplyResult::new);
    }

    @Override
    public void writeTo(final StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeList(leaseApplyResults);
    }

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();
        builder.field(LEASE_APPLY_RESULTS_FIELD, leaseApplyResults);
        builder.field(TOTAL_SHARDS, getTotalShards());
        builder.endObject();
        return builder;
    }

    private static final ObjectParser<RetainLatestCheckpointsResponse, Void> PARSER =
            new ObjectParser<>(
                    RetainLatestCheckpointsResponse.class.getSimpleName(),
                    false,
                    RetainLatestCheckpointsResponse::new
            );

    static {
        PARSER.declareObjectArray(RetainLatestCheckpointsResponse::setLeaseApplyResults,
                ShardLeaseApplyResult.PARSER, new ParseField(LEASE_APPLY_RESULTS_FIELD));
    }


    public static RetainLatestCheckpointsResponse fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }

    @Override
    public boolean isFragment() {
        return super.isFragment();
    }
}
