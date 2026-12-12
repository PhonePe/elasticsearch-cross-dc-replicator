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
import java.util.List;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class EsGetTranslogChangesResponse implements ToXContentObject {
    private static final String CHANGES_FIELD = "changes";
    private static final String FROM_SEQ_NO_FIELD = "fromSeqNo";
    private static final String MAX_SEQ_NO_OF_UPDATES_OR_DELETES_FIELD = "maxSeqNoOfUpdatesOrDeletes";
    private static final String LAST_SYNCED_GLOBAL_CHECKPOINT_FIELD = "lastSyncedGlobalCheckpoint";
    private static final String DOCUMENT_IDS_FIELD = "documentIds";

    List<SerializedTranslog> changes;
    List<String> documentIds;
    long fromSeqNo;
    long maxSeqNoOfUpdatesOrDeletes;
    long lastSyncedGlobalCheckpoint;

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();
        builder.field(CHANGES_FIELD, changes);
        builder.field(FROM_SEQ_NO_FIELD, fromSeqNo);
        builder.field(MAX_SEQ_NO_OF_UPDATES_OR_DELETES_FIELD, maxSeqNoOfUpdatesOrDeletes);
        builder.field(LAST_SYNCED_GLOBAL_CHECKPOINT_FIELD, lastSyncedGlobalCheckpoint);
        builder.field(DOCUMENT_IDS_FIELD, documentIds);
        builder.endObject();
        return builder;
    }

    private static final ObjectParser<EsGetTranslogChangesResponse, Void> PARSER =
            new ObjectParser<>(
                    EsGetTranslogChangesResponse.class.getSimpleName(),
                    true,
                    EsGetTranslogChangesResponse::new
            );

    static {
        PARSER.declareObjectArray(EsGetTranslogChangesResponse::setChanges,
                SerializedTranslog.PARSER, new ParseField(CHANGES_FIELD));
        PARSER.declareLong(EsGetTranslogChangesResponse::setFromSeqNo, new ParseField(FROM_SEQ_NO_FIELD));
        PARSER.declareLong(EsGetTranslogChangesResponse::setMaxSeqNoOfUpdatesOrDeletes,
                new ParseField(MAX_SEQ_NO_OF_UPDATES_OR_DELETES_FIELD));
        PARSER.declareLong(EsGetTranslogChangesResponse::setLastSyncedGlobalCheckpoint,
                new ParseField(LAST_SYNCED_GLOBAL_CHECKPOINT_FIELD));
        PARSER.declareStringArray(EsGetTranslogChangesResponse::setDocumentIds, new ParseField(DOCUMENT_IDS_FIELD));
    }

    public static EsGetTranslogChangesResponse fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
