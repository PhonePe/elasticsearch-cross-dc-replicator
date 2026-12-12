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

import lombok.*;
import org.elasticsearch.client.Validatable;
import org.elasticsearch.xcontent.*;

import java.io.IOException;

@Builder
@Data
@AllArgsConstructor
@NoArgsConstructor
public class AddOrRenewRetentionLeaseRequest implements ToXContentObject, Validatable {
    private String clusterId;
    private String indexName;
    private String indexUUID;
    private int shardId;
    private long retainingSequenceNumber;

    private static final String CLUSTER_ID = "clusterId";
    private static final String INDEX_NAME = "indexName";
    private static final String INDEX_UUID_NAME = "indexUUID";
    private static final String SHARDID_NAME = "shardId";
    private static final String RETAINING_SEQ_NO_NAME = "retainingSequenceNumber";



    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field(CLUSTER_ID, clusterId);
        builder.field(INDEX_NAME, indexName);
        builder.field(INDEX_UUID_NAME, indexUUID);
        builder.field(SHARDID_NAME, shardId);
        builder.field(RETAINING_SEQ_NO_NAME, retainingSequenceNumber);
        builder.endObject();
        return builder;
    }

    private static final ObjectParser<AddOrRenewRetentionLeaseRequest, Void> PARSER =
            new ObjectParser<>(
                    AddOrRenewRetentionLeaseRequest.class.getSimpleName(),
                    true,
                    AddOrRenewRetentionLeaseRequest::new
            );

    static {
        PARSER.declareString(AddOrRenewRetentionLeaseRequest::setClusterId, new ParseField(CLUSTER_ID));
        PARSER.declareString(AddOrRenewRetentionLeaseRequest::setIndexName, new ParseField(INDEX_NAME));
        PARSER.declareString(AddOrRenewRetentionLeaseRequest::setIndexUUID, new ParseField(INDEX_UUID_NAME));
        PARSER.declareInt(AddOrRenewRetentionLeaseRequest::setShardId, new ParseField(SHARDID_NAME));
        PARSER.declareInt(AddOrRenewRetentionLeaseRequest::setRetainingSequenceNumber, new ParseField(RETAINING_SEQ_NO_NAME));
    }

    public static AddOrRenewRetentionLeaseRequest fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
