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

package com.phonepe.platform.es.replication.plugin.actions.settings;

import static com.phonepe.platform.es.replication.plugin.ReplicationPlugin.REPLICATOR_THREADPOOL_NAME;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;
import lombok.val;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.indices.settings.put.UpdateSettingsClusterStateUpdateRequest;
import org.elasticsearch.action.admin.indices.settings.put.UpdateSettingsRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.action.support.master.TransportMasterNodeAction;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.MetadataUpdateSettingsService;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.inject.Inject;
import org.elasticsearch.common.settings.IndexScopedSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.Index;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;

@Slf4j
public class TransportUpdateSettingAction extends TransportMasterNodeAction<SettingUpdateRequest, AcknowledgedResponse> {

    private final MetadataUpdateSettingsService updateSettingsService;
    private final IndexScopedSettings indexScopedSettings;

    @Inject
    public TransportUpdateSettingAction(TransportService transportService,
                                        ClusterService clusterService,
                                        ThreadPool threadPool,
                                        ActionFilters actionFilters,
                                        IndexNameExpressionResolver indexNameExpressionResolver,
                                        IndexScopedSettings indexScopedSettings,
                                        MetadataUpdateSettingsService updateSettingsService) {
        super(UpdateSettingAction.ACTION_NAME, transportService, clusterService, threadPool, actionFilters, SettingUpdateRequest::new, indexNameExpressionResolver, AcknowledgedResponse::readFrom, threadPool.executor(REPLICATOR_THREADPOOL_NAME));
        this.updateSettingsService = updateSettingsService;
        this.indexScopedSettings = indexScopedSettings;
    }

    @Override
    protected void masterOperation(Task task,
                                   SettingUpdateRequest request,
                                   ClusterState clusterState,
                                   ActionListener<AcknowledgedResponse> listener) throws Exception {
        log.info("Received request to update setting {} {}", request.getSettings(), request.getIndices());
        validateAndRemovePrivateSettingsNotExplicitlySet(request.getSettings(), indexScopedSettings);
        Settings changingSetting = Settings.builder()
                .loadFromMap(request.getSettings())
                .build();

        UpdateSettingsRequest updateSettingsRequest = new UpdateSettingsRequest(changingSetting, request.getIndices());
        final Index[] concreteIndices = indexNameExpressionResolver.concreteIndices(clusterState, updateSettingsRequest);
        UpdateSettingsClusterStateUpdateRequest clusterStateUpdateRequest = new UpdateSettingsClusterStateUpdateRequest()
                .indices(concreteIndices)
                .settings(changingSetting)
                .ackTimeout(request.ackTimeout())
                .masterNodeTimeout(request.masterNodeTimeout());
        updateSettingsService.updateSettings(clusterStateUpdateRequest, new ActionListener<>() {
            @Override
            public void onResponse(AcknowledgedResponse response) {
                listener.onResponse(response);
            }

            @Override
            public void onFailure(Exception t) {
                listener.onFailure(t);
            }
        });
    }

    @Override
    protected ClusterBlockException checkBlock(SettingUpdateRequest request, ClusterState state) {
        return null;
    }

    private static void validateAndRemovePrivateSettingsNotExplicitlySet(Map<String, Object> settings,
                                                                         IndexScopedSettings indexScopedSettings) {
        Set<String> sett = new HashSet<>(settings.keySet());
        for (final String key : sett) {
            val setting = indexScopedSettings.get(key);
            if (setting == null && indexScopedSettings.isPrivateSetting(key)) {
                settings.remove(key);
            } else if (setting != null && (setting.isPrivateIndex() || indexScopedSettings.isPrivateSetting(key) || indexScopedSettings.isFinalSetting(key))) {
                settings.remove(key);
            }
        }
    }
}
