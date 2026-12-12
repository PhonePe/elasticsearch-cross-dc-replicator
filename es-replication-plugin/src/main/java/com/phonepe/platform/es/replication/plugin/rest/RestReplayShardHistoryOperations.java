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
import com.phonepe.platform.es.replication.plugin.actions.replay.ReplayChangesResponse;
import com.phonepe.platform.es.replication.plugin.exceptions.MappingUpdateRequiredException;
import com.phonepe.platform.es.replication.plugin.utils.RestUtil;
import com.phonepe.platform.es.replicator.models.ReplayTranslogChangesRequest;
import com.phonepe.platform.es.replicator.models.ReplayTranslogChangesResponse;
import com.phonepe.platform.es.replicator.models.ErrorCode;
import lombok.SneakyThrows;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.rest.*;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

public class RestReplayShardHistoryOperations extends BaseRestHandler {
    public static final String URL = "/_plugin/replication/translog/replay";
    protected Logger log = LogManager.getLogger(getClass());

    private final ClusterService clusterService;

    public RestReplayShardHistoryOperations(final ClusterService clusterService) {
        this.clusterService = clusterService;
    }

    @Override
    public List<Route> routes() {
        return Collections.singletonList(new Route(RestRequest.Method.POST, URL));
    }

    @Override
    public String getName() {
        return RestReplayShardHistoryOperations.class.getName();
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient nodeClient) throws IOException {

        ReplayTranslogChangesRequest replayTranslogChangesRequest = ReplayTranslogChangesRequest.fromXContent(request.contentParser());

        return channel -> {
            log.debug("Got apply changes request for indexName: {}, ShardId: {}", replayTranslogChangesRequest.getIndexName(),
                    replayTranslogChangesRequest.getShardId());

            IndexMetadata targetIndex = clusterService.state().metadata()
                    .index(replayTranslogChangesRequest.getIndexName());

            if (targetIndex == null) {
                ReplayTranslogChangesResponse replayTranslogChangesResponse = ReplayTranslogChangesResponse.builder()
                        .success(false)
                        .errorCode(ErrorCode.INDEX_DOES_NOT_EXISTS)
                        .sequence(-1)
                        .build();

                XContentBuilder builder = XContentFactory.jsonBuilder();

                RestResponse response = new RestResponse(RestStatus.OK,
                        replayTranslogChangesResponse.toXContent(builder, ToXContent.EMPTY_PARAMS));
                channel.sendResponse(response);
                return;
            }

            ShardId shardId = new ShardId(replayTranslogChangesRequest.getIndexName(), targetIndex.getIndexUUID(), replayTranslogChangesRequest.getShardId());

            List<Translog.Operation> ops = translateToTranslogOp(replayTranslogChangesRequest);

            ReplayChangesRequest applyChangesRequest = new ReplayChangesRequest(
                    shardId,
                    replayTranslogChangesRequest.getIndexName(),
                    ops,
                    replayTranslogChangesRequest.getMaxSeqNoOfUpdatesOrDeletes());

            if (replayTranslogChangesRequest.getRefreshPolicy() != null) {
                applyChangesRequest.setRefreshPolicy(replayTranslogChangesRequest.getRefreshPolicy());
            }

            nodeClient.execute(ReplayChangesAction.INSTANCE, applyChangesRequest, new ActionListener<>() {
                @Override
                @SneakyThrows
                public void onResponse(ReplayChangesResponse applyChangesResponse) {
                    log.debug("Received response {}, shardId: {}", applyChangesResponse, shardId);

                    ReplayTranslogChangesResponse replayTranslogChangesResponse = ReplayTranslogChangesResponse.builder()
                            .success(applyChangesResponse.isSuccess())
                            .sequence(applyChangesResponse.getLastSuccessfulSeqNo())
                            .errorCode(applyChangesResponse.getErrorCode())
                            .lastKnownGlobalCheckpoint(applyChangesResponse.getLocalCheckpoint())
                            .lastKnownLocalCheckpoint(applyChangesResponse.getLocalCheckpoint())
                            .build();

                    XContentBuilder builder = XContentFactory.jsonBuilder();

                    RestResponse response = new RestResponse(RestStatus.OK,
                            replayTranslogChangesResponse.toXContent(builder, ToXContent.EMPTY_PARAMS));
                    channel.sendResponse(response);
                }

                @SneakyThrows
                @Override
                public void onFailure(Exception e) {
                    log.error("Error replaying translog operations on shard: {}", shardId, e);

                    ReplayTranslogChangesResponse.ReplayTranslogChangesResponseBuilder replayTranslogResponse = ReplayTranslogChangesResponse.builder()
                            .success(false)
                            .errorMessage(e.getLocalizedMessage());

                    if (e instanceof MappingUpdateRequiredException) {
                        replayTranslogResponse.errorCode(ErrorCode.MAPPING_UPDATE_REQUIRED);
                        replayTranslogResponse.errorMessage(((MappingUpdateRequiredException) e).getDetailedMessage());
                    }

                    XContentBuilder builder = XContentFactory.jsonBuilder();
                    channel.sendResponse(new RestResponse(RestStatus.INTERNAL_SERVER_ERROR,
                            replayTranslogResponse.build().toXContent(builder, ToXContent.EMPTY_PARAMS)));
                }
            });

        };
    }

    private static List<Translog.Operation> translateToTranslogOp(final ReplayTranslogChangesRequest replayTranslogChangesRequest) {
        return replayTranslogChangesRequest.getTranslogs()
                .stream()
                .map(RestUtil::deserializeTranslog)
                .collect(Collectors.toList());
    }
}
