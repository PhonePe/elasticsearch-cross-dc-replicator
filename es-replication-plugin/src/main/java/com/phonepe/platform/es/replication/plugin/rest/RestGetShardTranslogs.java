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
import com.phonepe.platform.es.replication.plugin.actions.changes.GetChangesResponse;
import com.phonepe.platform.es.replication.plugin.utils.RestUtil;
import com.phonepe.platform.es.replicator.models.EsGetTranslogChangesResponse;
import lombok.SneakyThrows;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.client.node.NodeClient;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.BytesRestResponse;
import org.elasticsearch.rest.RestController;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

public class RestGetShardTranslogs extends BaseRestHandler {
    public static final String URL = "/_plugin/replication/shard/translog/changes";
    private static final Logger log = LogManager.getLogger(RestGetShardTranslogs.class);

    public RestGetShardTranslogs(final Settings settings, final RestController restController) {

    }

    @Override
    public List<Route> routes() {
        return Collections.singletonList(new Route(RestRequest.Method.GET, URL));
    }

    @Override
    public String getName() {
        return RestGetShardTranslogs.class.getName();
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient nodeClient)  {

        String indexName = request.param("indexName");
        String indexUUID = request.param("indexUUID");
        int shard = request.paramAsInt("shardId", -1);
        long fromSeqNo = request.paramAsLong("fromSeqNo", 0);
        long toSeqNo = request.paramAsLong("toSeqNo", 0);
        long maxBatchSizeInBytes = request.paramAsLong("maxBatchSizeInBytes", (long) 32 * 1024 * 1024);
        long maxDocumentSizeInBatch = request.paramAsLong("maxDocumentSizeInBatch", (long) 5 * 1024 * 1024);
        boolean preferTranslog = request.paramAsBoolean("preferTranslog", false);
        ShardId shardId = new ShardId(indexName, indexUUID, shard);



        return channel -> {
            GetChangesRequest getChangesRequest = new GetChangesRequest(shardId, fromSeqNo, toSeqNo, maxBatchSizeInBytes, maxDocumentSizeInBatch, preferTranslog);
            log.debug("REST: fetching changes from {} -> {}", fromSeqNo, toSeqNo);
            nodeClient.execute(GetChangesAction.INSTANCE, getChangesRequest, new ActionListener<>() {
                @Override
                @SneakyThrows
                public void onResponse(GetChangesResponse getChangesResponse) {

                    EsGetTranslogChangesResponse response = EsGetTranslogChangesResponse.builder()
                            .changes(getChangesResponse.getChanges().stream().map(RestUtil::translate).collect(Collectors.toList()))
                            .fromSeqNo(getChangesRequest.getFromSeqNo())
                            .lastSyncedGlobalCheckpoint(getChangesResponse.getLastSyncedGlobalCheckpoint())
                            .maxSeqNoOfUpdatesOrDeletes(getChangesResponse.getMaxSeqNoOfUpdatesOrDeletes())
                            .fromSeqNo(getChangesResponse.getFromSeqNo())
                            .documentIds(getChangesResponse.getDocumentIds())
                            .build();

                    XContentBuilder builder = XContentFactory.jsonBuilder();
                    channel.sendResponse(new BytesRestResponse(RestStatus.OK, response.toXContent(builder, ToXContent.EMPTY_PARAMS)));
                }

                @Override
                public void onFailure(Exception e) {
                    log.error("Error getting shard history operations for {}", getChangesRequest, e);
                    try {
                        channel.sendResponse(new BytesRestResponse(channel, e));
                    } catch (IOException ex) {
                        throw new ElasticsearchException(ex);
                    }
                }
            });

        };
    }
}
