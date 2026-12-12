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

import com.phonepe.platform.es.replication.plugin.actions.settings.SettingUpdateRequest;
import com.phonepe.platform.es.replication.plugin.actions.settings.UpdateSettingAction;
import com.phonepe.platform.es.replicator.models.UpdateSettingRequest;

import com.phonepe.platform.es.replicator.models.UpdateSettingsResponse;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.node.NodeClient;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.BytesRestResponse;
import org.elasticsearch.rest.RestController;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestStatus;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

@Slf4j
public class RestUpdateSettings extends BaseRestHandler {

    public static final String URL = "/_plugin/replication/settings/update";
    public RestUpdateSettings(final Settings settings, final RestController restController) {

    }

    @Override
    public String getName() {
        return RestUpdateSettings.class.getName();
    }

    @Override
    public List<Route> routes() {
        return Collections.singletonList(new Route(RestRequest.Method.POST, URL));
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) throws IOException {
        UpdateSettingRequest updateSettingRequest = UpdateSettingRequest.fromXContent(request.contentParser());
        if (Strings.isNullOrEmpty(updateSettingRequest.getIndexNamePattern())){
            throw new IllegalArgumentException(" indexNamePattern can not be null or empty. Please pass indices on which the settings should be applied");
        }
        return channel -> {
            SettingUpdateRequest settingUpdateRequest = new SettingUpdateRequest(
                    new String[]{updateSettingRequest.getIndexNamePattern()}, updateSettingRequest.getSettings());
            client.execute(UpdateSettingAction.INSTANCE, settingUpdateRequest, new ActionListener<>() {
                @SneakyThrows
                @Override
                public void onResponse(AcknowledgedResponse settingUpdateResponse) {
                    UpdateSettingsResponse updateSettingsResponse = UpdateSettingsResponse.builder()
                            .success(settingUpdateResponse.isAcknowledged())
                            .build();
                    XContentBuilder builder = XContentFactory.jsonBuilder();
                    BytesRestResponse response = new BytesRestResponse(RestStatus.OK,
                            updateSettingsResponse.toXContent(builder, ToXContent.EMPTY_PARAMS));
                    channel.sendResponse(response);
                }

                @SneakyThrows
                @Override
                public void onFailure(Exception e) {
                    log.error("Rest: Request Failed with an Exception {}", request, e);
                    UpdateSettingsResponse.UpdateSettingsResponseBuilder updateSettingsResponse = UpdateSettingsResponse.builder()
                            .success(false)
                            .errorMessage(e.getLocalizedMessage());
                    XContentBuilder builder = XContentFactory.jsonBuilder();
                    channel.sendResponse(new BytesRestResponse(RestStatus.INTERNAL_SERVER_ERROR,
                            updateSettingsResponse.build().toXContent(builder, ToXContent.EMPTY_PARAMS)));
                }
            });

        };
    }
}
