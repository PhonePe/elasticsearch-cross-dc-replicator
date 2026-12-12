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

package com.phonepe.platform.es.replication.plugin.actions.stats;

import com.phonepe.platform.es.replication.plugin.injection.PluginProvider;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.master.TransportMasterNodeReadAction;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.inject.Inject;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;

import static com.phonepe.platform.es.replication.plugin.ReplicationPlugin.REPLICATOR_THREADPOOL_NAME;

public class TransportPluginStatsAction extends TransportMasterNodeReadAction<PluginStatsRequest, PluginStatsResponse> {

    private PluginProvider pluginProvider;

    @Inject
    public TransportPluginStatsAction(TransportService transportService,
                                      ClusterService clusterService,
                                      ThreadPool threadPool,
                                      ActionFilters actionFilters,
                                      IndexNameExpressionResolver indexNameExpressionResolver,
                                      PluginProvider pluginProvider) {
        super(PluginStatsAction.ACTION_NAME,
                transportService,
                clusterService,
                threadPool,
                actionFilters,
                PluginStatsRequest::new,
                indexNameExpressionResolver,
                PluginStatsResponse::new,
                threadPool.executor(REPLICATOR_THREADPOOL_NAME));
        this.pluginProvider = pluginProvider;
    }

    @Override
    protected void masterOperation(Task task,
                                   PluginStatsRequest request,
                                   ClusterState state,
                                   ActionListener<PluginStatsResponse> listener) {
        listener.onResponse(new PluginStatsResponse(pluginProvider.get()));
    }

    @Override
    protected ClusterBlockException checkBlock(PluginStatsRequest request, ClusterState state) {
        return null;
    }
}
