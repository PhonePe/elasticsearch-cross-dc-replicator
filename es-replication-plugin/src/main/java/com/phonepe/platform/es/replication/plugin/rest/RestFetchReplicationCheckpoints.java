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

import com.phonepe.platform.es.replication.plugin.actions.metadata.checkpoint.FetchCheckpointsAction;
import com.phonepe.platform.es.replication.plugin.actions.metadata.checkpoint.FetchCheckpointsRequest;
import com.phonepe.platform.es.replication.plugin.actions.metadata.checkpoint.FetchCheckpointsResponse;
import com.phonepe.platform.es.replicator.models.checkpoint.AllIndicesCheckpoints;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.client.node.NodeClient;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.rest.*;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;

import java.util.Collections;
import java.util.List;

@Slf4j
public class RestFetchReplicationCheckpoints extends BaseRestHandler {

    public static final String URL = "/_plugin/replication/index/checkpoints";

    public RestFetchReplicationCheckpoints(final Settings settings, final RestController restController) {
    }

    @Override
    public List<Route> routes() {
        return Collections.singletonList(new Route(RestRequest.Method.GET, URL));
    }

    @Override
    public String getName() {
        return RestFetchReplicationCheckpoints.class.getName();
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient nodeClient) {
        return channel -> {
            FetchCheckpointsRequest req = new FetchCheckpointsRequest();
            nodeClient.execute(FetchCheckpointsAction.INSTANCE, req, new ActionListener<FetchCheckpointsResponse>() {
                @SneakyThrows
                @Override
                public void onResponse(final FetchCheckpointsResponse response) {
                    XContentBuilder builder = XContentFactory.jsonBuilder();

                    AllIndicesCheckpoints checkpointsInfo = AllIndicesCheckpoints.builder()
                            .checkpointsMetadata(response.getCheckpointsMetadata())
                            .build();

                    channel.sendResponse(
                            new BytesRestResponse(RestStatus.OK, checkpointsInfo.toXContent(builder, ToXContent.EMPTY_PARAMS)));
                }

                @Override
                public void onFailure(final Exception e) {
                    log.error("Error fetching checkpoints: ", e);
                    channel.sendResponse(new BytesRestResponse(RestStatus.INTERNAL_SERVER_ERROR, e.getLocalizedMessage()));
                }
            });
        };
    }
}
