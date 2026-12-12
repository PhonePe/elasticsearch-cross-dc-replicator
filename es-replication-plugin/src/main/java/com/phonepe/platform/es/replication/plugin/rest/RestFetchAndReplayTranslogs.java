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

import com.phonepe.platform.es.replication.plugin.actions.replay.ReplayChangesAction;
import com.phonepe.platform.es.replication.plugin.actions.replay.ReplayChangesRequest;
import com.phonepe.platform.es.replication.plugin.client.ConnectorRestClient;
import com.phonepe.platform.es.replication.plugin.rest.listeners.ReplayChangesActionListener;
import com.phonepe.platform.es.replication.plugin.utils.RestUtil;
import com.phonepe.platform.es.replicator.models.ErrorCode;
import com.phonepe.platform.es.replicator.models.EsGetTranslogChangesResponse;
import com.phonepe.platform.es.replicator.models.FetchAndReplayRequest;
import com.phonepe.platform.es.replicator.models.ReplayTranslogChangesResponse;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.inject.Inject;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.RestChannel;
import org.elasticsearch.rest.RestController;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestStatus;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static com.phonepe.platform.es.replication.plugin.utils.RestUtil.sendSafeResponse;

@Slf4j
public class RestFetchAndReplayTranslogs extends BaseRestHandler {
    public static final String URL = "/_plugin/replication/translog/fetch-and-replay";
    private static final int INVALID_SEQUENCE = -1;

    private final ConnectorRestClient connectorRestClient;
    private final ClusterService clusterService;

    @Inject
    public RestFetchAndReplayTranslogs(Settings settings,
                                       RestController restController,
                                       ConnectorRestClient connectorRestClient,
                                       ClusterService clusterService) {
        this.connectorRestClient = connectorRestClient;
        this.clusterService = clusterService;
    }

    @Override
    public List<Route> routes() {
        return Collections.singletonList(new Route(RestRequest.Method.POST, URL));
    }

    @Override
    public String getName() {
        return RestFetchAndReplayTranslogs.class.getName();
    }

    @Override
    protected RestChannelConsumer prepareRequest(final RestRequest request, final NodeClient nodeClient) {
        FetchAndReplayRequest fetchAndReplayRequest;
        try {
            fetchAndReplayRequest = FetchAndReplayRequest.fromXContent(request.contentParser());
        } catch (Exception e) {
            log.error("Error preparing fetch-and-replay request", e);
            return channel -> {
                final ReplayTranslogChangesResponse response = buildErrorResponse(ErrorCode.TRANSLOG_FETCH_FAILED,
                        "Failed to prepare fetch-and-replay request: " + e.getLocalizedMessage());
                sendSafeResponse(channel, response, RestStatus.BAD_REQUEST);
            };
        }
        return channel -> fetchAndReplayTranslogs(fetchAndReplayRequest, nodeClient, channel, request.getHeaders());
    }

    private void fetchAndReplayTranslogs(final FetchAndReplayRequest request,
                                         final NodeClient nodeClient,
                                         final RestChannel channel,
                                         final Map<String, List<String>> headers) {
        log.debug("Got translog fetch-and-replay request, largeTranslogDocId: {}, callbackUrl: {}",
                request.getLargeTranslogDocumentId(), request.getCallbackUrl());
        final EsGetTranslogChangesResponse translogResponse;
        try {
            log.info("Fetching translogs from callbackUrl: {},", request.getCallbackUrl());
            translogResponse = this.connectorRestClient.getTranslogChanges(headers, request.getCallbackUrl());
            if (translogResponse == null || translogResponse.getChanges() == null || translogResponse.getChanges().isEmpty()) {
                log.error("No translogs fetched from source for index: {}, shard: {}, largeTranslogDocId: {}",
                        request.getIndexName(), request.getShardId(), request.getLargeTranslogDocumentId());

                final ReplayTranslogChangesResponse response = buildErrorResponse(ErrorCode.TRANSLOG_FETCH_FAILED,
                        "No translogs found for document ID: " + request.getLargeTranslogDocumentId());
                sendSafeResponse(channel, response, RestStatus.OK);
                return;
            }
            log.info("Successfully fetched {} large translogs from source cluster for index: {}, shard: {}",
                    translogResponse.getChanges().size(), request.getIndexName(), request.getShardId());

            replayTranslogs(request, translogResponse, nodeClient, channel);
        } catch (final Exception e) {
            log.error("Error calling sink connector for index: {}, shard: {}", request.getIndexName(), request.getShardId(), e);

            final ReplayTranslogChangesResponse response = buildErrorResponse(ErrorCode.TRANSLOG_FETCH_FAILED,
                    "Failed to fetch large translogs: " + e.getLocalizedMessage());
            sendSafeResponse(channel, response, RestStatus.OK);
        }
    }

    private void replayTranslogs(final FetchAndReplayRequest request,
                                 final EsGetTranslogChangesResponse translogResponse,
                                 final NodeClient nodeClient,
                                 final RestChannel channel) {
        final List<Translog.Operation> operations = translogResponse.getChanges().stream().map(RestUtil::deserializeTranslog).toList();
        final IndexMetadata targetIndex = clusterService.state().metadata().index(request.getIndexName());

        if (targetIndex == null) {
            ReplayTranslogChangesResponse replayTranslogChangesResponse = ReplayTranslogChangesResponse.builder()
                    .success(false)
                    .errorCode(ErrorCode.INDEX_DOES_NOT_EXISTS)
                    .sequence(-1)
                    .build();

            sendSafeResponse(channel, replayTranslogChangesResponse, RestStatus.OK);
            return;
        }

        final ShardId shardId = new ShardId(request.getIndexName(), targetIndex.getIndexUUID(), request.getShardId());
        final ReplayChangesRequest replayChangesRequest = new ReplayChangesRequest(shardId, request.getIndexName(), operations,
                translogResponse.getMaxSeqNoOfUpdatesOrDeletes());

        if (request.getRefreshPolicy() != null) {
            replayChangesRequest.setRefreshPolicy(request.getRefreshPolicy());
        }

        nodeClient.execute(ReplayChangesAction.INSTANCE, replayChangesRequest, new ReplayChangesActionListener(request, channel));
    }

    private ReplayTranslogChangesResponse buildErrorResponse(final ErrorCode errorCode, final String errorMessage) {
        return ReplayTranslogChangesResponse.builder()
                .success(false)
                .errorCode(errorCode)
                .errorMessage(errorMessage)
                .sequence(INVALID_SEQUENCE)
                .build();
    }
}
