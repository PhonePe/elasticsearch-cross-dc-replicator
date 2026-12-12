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
import org.elasticsearch.xcontent.*;

import java.io.IOException;
import java.util.List;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class AddOrRenewLatestShardRetentionLeaseSequenceResult implements ToXContentObject {
    private List<ShardLeaseApplyResult> result;

    private static final String RESULT_FIELD = "result";

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field(RESULT_FIELD, result);
        builder.endObject();
        return builder;
    }

    public static final ObjectParser<AddOrRenewLatestShardRetentionLeaseSequenceResult, Void> PARSER =
            new ObjectParser<>(
                    AddOrRenewLatestShardRetentionLeaseSequenceResult.class.getSimpleName(),
                    false,
                    AddOrRenewLatestShardRetentionLeaseSequenceResult::new
            );

    static {
        PARSER.declareObjectArray(AddOrRenewLatestShardRetentionLeaseSequenceResult::setResult,
                ShardLeaseApplyResult.PARSER, new ParseField(RESULT_FIELD));
    }


    public static AddOrRenewLatestShardRetentionLeaseSequenceResult fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
