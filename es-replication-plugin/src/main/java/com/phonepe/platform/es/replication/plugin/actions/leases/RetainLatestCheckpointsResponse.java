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

import com.phonepe.platform.es.replication.plugin.utils.BroadcastResponseParserUtils;
import com.phonepe.platform.es.replicator.models.leases.ShardLeaseApplyResult;
import java.util.Arrays;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.Setter;
import org.elasticsearch.action.support.DefaultShardOperationFailedException;
import org.elasticsearch.action.support.broadcast.BaseBroadcastResponse;
import org.elasticsearch.action.support.broadcast.BroadcastResponse;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.*;

import java.io.IOException;
import java.util.List;

@Getter
@Setter
@EqualsAndHashCode
@SuppressWarnings("java:S110") // This class has 6 parents which is greater than 5 authorized.
public class RetainLatestCheckpointsResponse extends BroadcastResponse implements ToXContentFragment, Writeable {
    private List<ShardLeaseApplyResult> leaseApplyResults;

    public static final String TOTAL_SHARDS = "totalShards";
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
        this.leaseApplyResults = in.readCollectionAsList(ShardLeaseApplyResult::new);
    }

    @Override
    public void writeTo(final StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeCollection(leaseApplyResults);
    }

    @Override
    protected void addCustomXContentFields(XContentBuilder builder, Params params) throws IOException {
        builder.field(LEASE_APPLY_RESULTS_FIELD, leaseApplyResults);
    }

    static final ConstructingObjectParser<RetainLatestCheckpointsResponse, Void> PARSER = new ConstructingObjectParser<>(
            RetainLatestCheckpointsResponse.class.getSimpleName(),
            false,
            arg -> {
                BaseBroadcastResponse response = (BaseBroadcastResponse) arg[0];
                return new RetainLatestCheckpointsResponse(
                        response.getTotalShards(),
                        response.getSuccessfulShards(),
                        response.getFailedShards(),
                        Arrays.asList(response.getShardFailures()),
                        (List<ShardLeaseApplyResult>) arg[1]
                );
            }
    );



    static {
        BroadcastResponseParserUtils.declareBroadcastFields(PARSER);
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
