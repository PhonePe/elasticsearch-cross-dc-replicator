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


import com.phonepe.platform.es.replication.plugin.actions.stats.PluginStatsAction;
import com.phonepe.platform.es.replication.plugin.actions.stats.PluginStatsResponse;
import com.phonepe.platform.es.replication.plugin.actions.stats.PluginStatsRequest;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.client.node.NodeClient;
import org.elasticsearch.common.settings.Settings;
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

@Slf4j
public class RestGetPluginStats extends BaseRestHandler {
    public static final String URL = "/_index/plugin/stats";

    public RestGetPluginStats(Settings settings, RestController restController){}

    @Override
    public String getName() {
        return RestGetPluginStats.class.getName();
    }

    @Override
    public List<Route> routes() {
        return Collections.singletonList(new Route(RestRequest.Method.GET, URL));
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) throws IOException {
        PluginStatsRequest pluginStatsRequest = new PluginStatsRequest();

        return  channel -> client.execute(PluginStatsAction.INSTANCE,
                pluginStatsRequest,
                new ActionListener<PluginStatsResponse>() {

                    @SneakyThrows
                    @Override
                    public void onResponse(PluginStatsResponse pluginResponse) {
                        try {
                            XContentBuilder builder = XContentFactory.jsonBuilder();
                            BytesRestResponse response = new BytesRestResponse(RestStatus.OK,
                                    pluginResponse.toXContent(builder, ToXContent.EMPTY_PARAMS));
                            channel.sendResponse(response);
                        } catch (IOException e) {
                            log.error("Error while transforming response for stats", e);
                            channel.sendResponse(new BytesRestResponse(RestStatus.INTERNAL_SERVER_ERROR, e.getLocalizedMessage()));
                        }

                    }

                    @Override
                    public void onFailure(Exception e) {
                        log.error("Error while fetching stats", e);
                        channel.sendResponse(new BytesRestResponse(RestStatus.INTERNAL_SERVER_ERROR, e.getLocalizedMessage()));
                    }
                });
    }
}
