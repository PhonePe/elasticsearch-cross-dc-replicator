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

import com.phonepe.platform.es.replication.plugin.actions.leases.RetainLatestCheckpointsAction;
import com.phonepe.platform.es.replication.plugin.actions.leases.RetainLatestCheckpointsRequest;
import com.phonepe.platform.es.replication.plugin.actions.leases.RetainLatestCheckpointsResponse;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewLatestShardRetentionLeaseSequenceResult;
import lombok.SneakyThrows;
import lombok.val;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.client.node.NodeClient;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.rest.*;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

public class RestRetainLatestSequences extends BaseRestHandler {
    public static final String URL = "/_plugin/replication/lease/retain";
    private static final Logger log = LogManager.getLogger(RestRetainLatestSequences.class);

    public RestRetainLatestSequences(final Settings settings,
                                     final RestController restController) {
    }

    @Override
    public String getName() {
        return RestRetainLatestSequences.class.getName();
    }

    @Override
    public List<Route> routes() {
        return Collections.singletonList(new Route(RestRequest.Method.POST, URL));
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) throws IOException {
        val indices = request.param("index");
        val clusterId = request.param("clusterId");

        return channel -> {
            RetainLatestCheckpointsRequest req = new RetainLatestCheckpointsRequest();
            req.indices(indices);
            req.setClusterId(clusterId);

            client.execute(RetainLatestCheckpointsAction.INSTANCE, req, new ActionListener<>() {
                @Override
                @SneakyThrows
                public void onResponse(RetainLatestCheckpointsResponse response) {
                    val result = AddOrRenewLatestShardRetentionLeaseSequenceResult.builder()
                            .result(response.getLeaseApplyResults())
                            .build();

                    XContentBuilder builder = XContentFactory.jsonBuilder();
                    channel.sendResponse(new BytesRestResponse(RestStatus.OK, result.toXContent(builder, ToXContent.EMPTY_PARAMS)));
                }

                @Override
                public void onFailure(Exception e) {
                    log.error("Error checkpointing", e);
                    channel.sendResponse(new BytesRestResponse(RestStatus.INTERNAL_SERVER_ERROR, e.getLocalizedMessage()));
                }
            });
        };
    }
}

