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

package com.phonepe.platform.es.replication.plugin.actions.index;

import static com.phonepe.platform.es.replication.plugin.ReplicationPlugin.REPLICATOR_THREADPOOL_NAME;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.indices.create.CreateIndexClusterStateUpdateRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.ActiveShardCount;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.action.support.master.ShardsAcknowledgedResponse;
import org.elasticsearch.action.support.master.TransportMasterNodeAction;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.MetadataCreateIndexService;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.inject.Inject;
import org.elasticsearch.common.settings.IndexScopedSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;

@Slf4j
public class TransportCreateIndexAction extends TransportMasterNodeAction<IndexCreationRequest, AcknowledgedResponse> {

    private final MetadataCreateIndexService metadataCreateIndexService;
    private final IndexScopedSettings indexScopedSettings;

    @Inject
    public TransportCreateIndexAction(TransportService transportService,
                                         ClusterService clusterService,
                                         ThreadPool threadPool,
                                         ActionFilters actionFilters,
                                         IndexNameExpressionResolver indexNameExpressionResolver,
                                         MetadataCreateIndexService metadataCreateIndexService,
                                      IndexScopedSettings indexScopedSettings) {
        super(CreateIndexAction.ACTION_NAME, transportService, clusterService, threadPool, actionFilters, IndexCreationRequest::new, indexNameExpressionResolver, AcknowledgedResponse::readFrom, threadPool.executor(REPLICATOR_THREADPOOL_NAME));
        this.metadataCreateIndexService = metadataCreateIndexService;
        this.indexScopedSettings = indexScopedSettings;
    }

    @Override
    protected void masterOperation(Task task,
                                   IndexCreationRequest request,
                                   ClusterState state,
                                   ActionListener<AcknowledgedResponse> listener) throws Exception {


        String cause ="api";

        validatePrivateSettingsNotExplicitlySet(request.getSettings(), indexScopedSettings);

        Settings changingSetting = Settings.builder()
                .loadFromMap(request.getSettings())
                .build();

        final String indexName = IndexNameExpressionResolver.resolveDateMathExpression(request.getIndices()[0]);
        indexScopedSettings.validateUpdate(changingSetting);

        final CreateIndexClusterStateUpdateRequest updateRequest =
                new CreateIndexClusterStateUpdateRequest(cause, indexName, request.getIndices()[0])
                        .ackTimeout(request.ackTimeout())
                        .masterNodeTimeout(request.masterNodeTimeout())
                        .settings(changingSetting)
                        .waitForActiveShards(ActiveShardCount.ONE);

        metadataCreateIndexService.createIndex(updateRequest,  new ActionListener<>(){
            @Override
            public void onResponse(ShardsAcknowledgedResponse createIndexClusterStateUpdateResponse) {
                listener.onResponse(createIndexClusterStateUpdateResponse);
            }

            @Override
            public void onFailure(Exception e) {
                listener.onFailure(e);
            }
        } );


    }

    @Override
    protected ClusterBlockException checkBlock(IndexCreationRequest request, ClusterState state) {
        return null;
    }

    private static void validatePrivateSettingsNotExplicitlySet(Map<String, Object> settings,
                                                                IndexScopedSettings indexScopedSettings) {
        Set<String> sett = new HashSet<>(settings.keySet());
        for (final String key : sett) {
            final Setting<?> setting = indexScopedSettings.get(key);
            if (setting == null && indexScopedSettings.isPrivateSetting(key)) {
                settings.remove(key);
            } else if (setting != null && (setting.isPrivateIndex() || indexScopedSettings.isPrivateSetting(key))) {
                settings.remove(key);
            }
        }
    }
}
