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

package com.phonepe.platform.es.replication.plugin.rest.listeners;

import com.phonepe.platform.es.replication.plugin.actions.changes.GetChangesResponse;
import com.phonepe.platform.es.replication.plugin.exceptions.EmptyTranslogChangesException;
import com.phonepe.platform.es.replicator.models.EsGetTranslogChangesResponse;
import com.phonepe.platform.es.replicator.models.StoreLargeTranslogRequest;
import com.phonepe.platform.es.replicator.models.StoreLargeTranslogResponse;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.rest.RestChannel;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;

import java.io.IOException;

import static com.phonepe.platform.es.replication.plugin.utils.RestUtil.sendSafeResponse;
import static com.phonepe.platform.es.replication.plugin.utils.RestUtil.serializeTranslog;

@Slf4j
public class GetAndIndexTranslogActionListener implements ActionListener<GetChangesResponse> {
    private final StoreLargeTranslogRequest storeRequest;
    private final RestChannel channel;
    private final NodeClient nodeClient;
    private final String documentId;

    public GetAndIndexTranslogActionListener(final StoreLargeTranslogRequest storeRequest,
                                    final RestChannel channel,
                                    final NodeClient nodeClient,
                                    final String documentId) {
        this.storeRequest = storeRequest;
        this.channel = channel;
        this.nodeClient = nodeClient;
        this.documentId = documentId;
    }

    @Override
    public void onResponse(GetChangesResponse getChangesResponse) {
        try {
            EsGetTranslogChangesResponse responsePojo = EsGetTranslogChangesResponse.builder()
                    .changes(getChangesResponse.getChanges().stream()
                            .map(translog -> serializeTranslog(translog, storeRequest.isLegacyTranslogSupportEnabled())).toList())
                    .fromSeqNo(getChangesResponse.getFromSeqNo())
                    .lastSyncedGlobalCheckpoint(getChangesResponse.getLastSyncedGlobalCheckpoint())
                    .maxSeqNoOfUpdatesOrDeletes(getChangesResponse.getMaxSeqNoOfUpdatesOrDeletes())
                    .documentIds(getChangesResponse.getDocumentIds())
                    .build();

            if (responsePojo.getChanges().isEmpty()) {
                log.error("No changes returned for request: {}", storeRequest);
                throw new EmptyTranslogChangesException("No changes returned for large translog request");
            }

            XContentBuilder sourceBuilder = buildDocumentSource(storeRequest, responsePojo);
            IndexRequest indexRequest = new IndexRequest(storeRequest.getLargeTranslogIndexName())
                    .id(documentId)
                    .source(sourceBuilder);

            nodeClient.index(indexRequest, new IndexTranslogActionListener(channel));

        } catch (Exception e) {
            onFailure(e);
        }
    }

    @Override
    public void onFailure(Exception e) {
        log.error("Failed to get changes for large translog", e);
        sendSafeResponse(channel, buildErrorResponse(e), RestStatus.OK);
    }

    private StoreLargeTranslogResponse buildErrorResponse(Exception ex) {
        return StoreLargeTranslogResponse.builder()
                .success(false)
                .errorMessage(ex.getMessage())
                .build();
    }

    private XContentBuilder buildDocumentSource(StoreLargeTranslogRequest request, EsGetTranslogChangesResponse response) throws IOException {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
        builder.field("indexName", request.getIndexName());
        builder.field("shardId", request.getShardId());
        builder.field("translogResponse");
        response.toXContent(builder, ToXContent.EMPTY_PARAMS);
        builder.field("storedAt", System.currentTimeMillis());
        builder.endObject();
        return builder;
    }


}

