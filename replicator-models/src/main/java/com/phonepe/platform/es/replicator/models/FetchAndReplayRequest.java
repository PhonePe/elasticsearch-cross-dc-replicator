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

import com.fasterxml.jackson.annotation.JsonIgnore;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.extern.jackson.Jacksonized;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.client.Validatable;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.*;

import java.io.IOException;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Jacksonized
@Builder
public class FetchAndReplayRequest implements Writeable, Writeable.Reader<FetchAndReplayRequest>, ToXContentObject, Validatable {
    private static final String INDEX_NAME_FIELD = "indexName";
    private static final String SHARD_ID_FIELD = "shardId";
    private static final String REFRESH_POLICY_FIELD = "refreshPolicy";
    private static final String LARGE_TRANSLOG_DOC_ID_FIELD = "largeTranslogDocumentId";
    private static final String CALLBACK_URL_FIELD = "callbackUrl";
    private static final String TO_SEQ_NO_FIELD = "toSeqNo";

    String indexName;
    int shardId;
    WriteRequest.RefreshPolicy refreshPolicy;
    String largeTranslogDocumentId;
    String callbackUrl;
    long toSeqNo;

    private static final ObjectParser<FetchAndReplayRequest, Void> PARSER =
            new ObjectParser<>(
                    "fetchandreplayrequest",
                    false,
                    FetchAndReplayRequest::new
            );

    static {
        PARSER.declareString(FetchAndReplayRequest::setIndexName, new ParseField(INDEX_NAME_FIELD));
        PARSER.declareInt(FetchAndReplayRequest::setShardId, new ParseField(SHARD_ID_FIELD));
        PARSER.declareStringOrNull(FetchAndReplayRequest::setRefreshPolicyFromString, new ParseField(REFRESH_POLICY_FIELD));
        PARSER.declareString(FetchAndReplayRequest::setLargeTranslogDocumentId, new ParseField(LARGE_TRANSLOG_DOC_ID_FIELD));
        PARSER.declareStringOrNull(FetchAndReplayRequest::setCallbackUrl, new ParseField(CALLBACK_URL_FIELD));
        PARSER.declareLong(FetchAndReplayRequest::setToSeqNo, new ParseField(TO_SEQ_NO_FIELD));
    }

    public static FetchAndReplayRequest fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field(INDEX_NAME_FIELD, indexName);
        builder.field(SHARD_ID_FIELD, shardId);
        builder.field(TO_SEQ_NO_FIELD, toSeqNo);
        if (refreshPolicy != null) {
            builder.field(REFRESH_POLICY_FIELD, refreshPolicy.getValue());
        }
        if (largeTranslogDocumentId != null) {
            builder.field(LARGE_TRANSLOG_DOC_ID_FIELD, largeTranslogDocumentId);
        }
        if (callbackUrl != null) {
            builder.field(CALLBACK_URL_FIELD, callbackUrl);
        }
        builder.endObject();
        return builder;
    }

    public void setRefreshPolicyFromString(String refreshPolicy) {
        if (refreshPolicy == null || refreshPolicy.isEmpty()) {
            this.refreshPolicy = null;
            return;
        }
        this.refreshPolicy = WriteRequest.RefreshPolicy.parse(refreshPolicy);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(indexName);
        out.writeInt(shardId);
        out.writeLong(toSeqNo);
        if (refreshPolicy != null) {
            out.writeBoolean(true);
            refreshPolicy.writeTo(out);
        } else {
            out.writeBoolean(false);
        }
        out.writeOptionalString(largeTranslogDocumentId);
    }

    @Override
    public FetchAndReplayRequest read(StreamInput in) throws IOException {
        this.setIndexName(in.readString());
        this.setShardId(in.readInt());
        this.setToSeqNo(in.readLong());
        if (in.readBoolean()) {
            this.setRefreshPolicy(WriteRequest.RefreshPolicy.readFrom(in));
        }
        this.setLargeTranslogDocumentId(in.readOptionalString());
        return this;
    }

    @Override
    @JsonIgnore
    public boolean isFragment() {
        return false;
    }
}
