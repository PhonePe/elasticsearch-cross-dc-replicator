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
import java.util.List;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Jacksonized
@Builder
public class ReplayTranslogChangesRequest implements Writeable, Writeable.Reader<ReplayTranslogChangesRequest>, ToXContentObject, Validatable {
    private static final String INDEXNAME_FIELD = "indexName";
    private static final String SHARDID_FIELD = "shardId";
    private static final String TRANSLOGS_FIELD = "translogs";
    private static final String MSU_FIELD = "maxSeqNoOfUpdatesOrDeletes";
    private static final String REFRESH_POLICY = "refreshPolicy";



    String indexName;
    int shardId;
    List<SerializedTranslog> translogs;

    long maxSeqNoOfUpdatesOrDeletes;

    WriteRequest.RefreshPolicy refreshPolicy;

    public int translogSize() {
        return translogs.stream()
                .map(x -> x.getTranslogBytes().length())
                .reduce(Integer::sum)
                .orElse(0);
    }

    private static final ObjectParser<ReplayTranslogChangesRequest, Void> PARSER =
            new ObjectParser<>(
                    "applytranslogrequest",
                    false, ReplayTranslogChangesRequest::new
            );

    static {
        PARSER.declareString(ReplayTranslogChangesRequest::setIndexName, new ParseField(INDEXNAME_FIELD));
        PARSER.declareInt(ReplayTranslogChangesRequest::setShardId, new ParseField(SHARDID_FIELD));
        PARSER.declareObjectArray(ReplayTranslogChangesRequest::setTranslogs, SerializedTranslog.PARSER  ,new ParseField(TRANSLOGS_FIELD));
        PARSER.declareLong(ReplayTranslogChangesRequest::setMaxSeqNoOfUpdatesOrDeletes, new ParseField(MSU_FIELD));
        PARSER.declareStringOrNull(ReplayTranslogChangesRequest::setRefreshPolicyFromString, new ParseField(REFRESH_POLICY));
    }


    @Override
    public void writeTo(final StreamOutput streamOutput) throws IOException {
        streamOutput.writeString(indexName);
        streamOutput.writeInt(shardId);
        streamOutput.writeList(translogs);
        streamOutput.writeLong(maxSeqNoOfUpdatesOrDeletes);
        if (refreshPolicy != null) {
            refreshPolicy.writeTo(streamOutput);
        }
    }

    @Override
    public ReplayTranslogChangesRequest read(final StreamInput streamInput) throws IOException {
        this.setIndexName(streamInput.readString());
        this.setShardId(streamInput.readInt());
        this.setTranslogs(streamInput.readList(SerializedTranslog::readFrom));
        this.setMaxSeqNoOfUpdatesOrDeletes(streamInput.readLong());
        if (streamInput.available() > 0) {
            this.setRefreshPolicy(WriteRequest.RefreshPolicy.readFrom(streamInput));
        }
        return this;
    }

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();
        builder.field(INDEXNAME_FIELD, indexName);
        builder.field(SHARDID_FIELD, shardId);
        builder.field(TRANSLOGS_FIELD, translogs);
        builder.field(MSU_FIELD, maxSeqNoOfUpdatesOrDeletes);
        builder.field(REFRESH_POLICY, refreshPolicy);
        builder.endObject();
        return builder;
    }

    @Override
    @JsonIgnore
    public boolean isFragment() {
        return false;
    }

    public void setRefreshPolicyFromString(String refreshPolicy) {
        this.refreshPolicy = WriteRequest.RefreshPolicy.valueOf(refreshPolicy);
    }
    public static ReplayTranslogChangesRequest fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
