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

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class StoreLargeTranslogRequest implements ToXContentObject {
    private static final String INDEX_NAME_FIELD = "indexName";
    private static final String INDEX_UUID_FIELD = "indexUUID";
    private static final String SHARD_ID_FIELD = "shardId";
    private static final String LARGE_TRANSLOG_INDEX_NAME_FIELD = "largeTranslogIndexName";
    private static final String FROM_SEQ_NO_FIELD = "fromSeqNo";
    private static final String TO_SEQ_NO_FIELD = "toSeqNo";
    private static final String MAX_DOCUMENT_SIZE_IN_BATCH_FIELD = "maxDocumentSizeInBatch";
    private static final String MAX_BATCH_SIZE_IN_BYTES_FIELD = "maxBatchSizeInBytes";
    private static final String LEGACY_TRANSLOG_SUPPORT_ENABLED = "legacyTranslogSupportEnabled";

    private String indexName;
    private String indexUUID;
    private int shardId;
    private String largeTranslogIndexName;
    private long fromSeqNo;
    private long toSeqNo;
    private long maxDocumentSizeInBatch;
    private long maxBatchSizeInBytes;
    private boolean legacyTranslogSupportEnabled;

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();
        builder.field(INDEX_NAME_FIELD, indexName);
        builder.field(INDEX_UUID_FIELD, indexUUID);
        builder.field(SHARD_ID_FIELD, shardId);
        builder.field(LARGE_TRANSLOG_INDEX_NAME_FIELD, largeTranslogIndexName);
        builder.field(FROM_SEQ_NO_FIELD, fromSeqNo);
        builder.field(TO_SEQ_NO_FIELD, toSeqNo);
        builder.field(MAX_DOCUMENT_SIZE_IN_BATCH_FIELD, maxDocumentSizeInBatch);
        builder.field(MAX_BATCH_SIZE_IN_BYTES_FIELD, maxBatchSizeInBytes);
        builder.field(LEGACY_TRANSLOG_SUPPORT_ENABLED, legacyTranslogSupportEnabled);
        builder.endObject();
        return builder;
    }

    private static final ObjectParser<StoreLargeTranslogRequest, Void> PARSER =
            new ObjectParser<>(
                    StoreLargeTranslogRequest.class.getSimpleName(),
                    true,
                    StoreLargeTranslogRequest::new
            );

    static {
        PARSER.declareString(StoreLargeTranslogRequest::setIndexName, new ParseField(INDEX_NAME_FIELD));
        PARSER.declareString(StoreLargeTranslogRequest::setIndexUUID, new ParseField(INDEX_UUID_FIELD));
        PARSER.declareInt(StoreLargeTranslogRequest::setShardId, new ParseField(SHARD_ID_FIELD));
        PARSER.declareString(StoreLargeTranslogRequest::setLargeTranslogIndexName, new ParseField(LARGE_TRANSLOG_INDEX_NAME_FIELD));
        PARSER.declareLong(StoreLargeTranslogRequest::setFromSeqNo, new ParseField(FROM_SEQ_NO_FIELD));
        PARSER.declareLong(StoreLargeTranslogRequest::setToSeqNo, new ParseField(TO_SEQ_NO_FIELD));
        PARSER.declareLong(StoreLargeTranslogRequest::setMaxDocumentSizeInBatch, new ParseField(MAX_DOCUMENT_SIZE_IN_BATCH_FIELD));
        PARSER.declareLong(StoreLargeTranslogRequest::setMaxBatchSizeInBytes, new ParseField(MAX_BATCH_SIZE_IN_BYTES_FIELD));
        PARSER.declareBoolean(StoreLargeTranslogRequest::setLegacyTranslogSupportEnabled, new ParseField(LEGACY_TRANSLOG_SUPPORT_ENABLED));
    }

    public static StoreLargeTranslogRequest fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
