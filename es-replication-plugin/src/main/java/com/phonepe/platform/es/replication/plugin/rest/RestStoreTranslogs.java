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

package com.phonepe.platform.es.replication.plugin.rest;

import com.phonepe.platform.es.replication.plugin.actions.changes.GetChangesAction;
import com.phonepe.platform.es.replication.plugin.actions.changes.GetChangesRequest;
import com.phonepe.platform.es.replication.plugin.rest.listeners.GetAndIndexTranslogActionListener;
import com.phonepe.platform.es.replicator.models.StoreLargeTranslogRequest;
import com.phonepe.platform.es.replicator.models.StoreLargeTranslogResponse;
import com.phonepe.platform.es.replicator.models.TranslogSequenceRange;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.client.node.NodeClient;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.RestChannel;
import org.elasticsearch.rest.RestController;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestStatus;

import java.util.Collections;
import java.util.List;

import static com.phonepe.platform.es.replication.plugin.utils.RestUtil.sendSafeResponse;

public class RestStoreTranslogs extends BaseRestHandler {
    public static final String URL = "/_plugin/replication/translog/store";
    private static final Logger log = LogManager.getLogger(RestStoreTranslogs.class);

    public RestStoreTranslogs(final Settings settings, final RestController restController) {
    }

    @Override
    public List<Route> routes() {
        return Collections.singletonList(new Route(RestRequest.Method.POST, URL));
    }

    @Override
    public String getName() {
        return RestStoreTranslogs.class.getName();
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient nodeClient) {
        final StoreLargeTranslogRequest storeRequest;
        try {
            storeRequest = StoreLargeTranslogRequest.fromXContent(request.contentParser());
        } catch (Exception ex) {
            return channel -> sendSafeResponse(channel, buildErrorResponse(ex), RestStatus.BAD_REQUEST);
        }

        return channel -> {
            try {
                if (storeRequest.getFromSeqNo() > storeRequest.getToSeqNo()) {
                    throw new IllegalArgumentException("fromSeqNo cannot be greater than toSeqNo");
                }

                ShardId shardId = new ShardId(storeRequest.getIndexName(), storeRequest.getIndexUUID(), storeRequest.getShardId());
                final String documentId = generateDocumentId(storeRequest);

                log.info("Storing large translog for index: {}, shard: {}, seqNos: {}-{}",
                        storeRequest.getIndexName(), storeRequest.getShardId(), storeRequest.getFromSeqNo(), storeRequest.getToSeqNo());

                GetChangesRequest getChangesRequest = new GetChangesRequest(
                        shardId,
                        storeRequest.getFromSeqNo(),
                        storeRequest.getToSeqNo(),
                        storeRequest.getMaxBatchSizeInBytes(),
                        storeRequest.getMaxDocumentSizeInBatch(),
                        storeRequest.isPreferTranslog());

                nodeClient.execute(GetChangesAction.INSTANCE, getChangesRequest,
                        new GetAndIndexTranslogActionListener(storeRequest, channel, nodeClient, documentId));

            } catch (Exception e) {
                log.error("Error processing store large translog request", e);
                sendSafeResponse(channel, buildErrorResponse(e), RestStatus.OK);
            }
        };
    }

    private String generateDocumentId(StoreLargeTranslogRequest request) {
        final TranslogSequenceRange sequenceRange = TranslogSequenceRange.builder()
                .indexName(request.getIndexName())
                .shardId(request.getShardId())
                .fromSeqNo(request.getFromSeqNo())
                .toSeqNo(request.getToSeqNo())
                .build();
        return sequenceRange.getDocumentId();
    }

    private StoreLargeTranslogResponse buildErrorResponse(Exception ex) {
        return StoreLargeTranslogResponse.builder()
                .success(false)
                .errorMessage(ex.getMessage())
                .build();
    }
}