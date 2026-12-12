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

package com.phonepe.platform.es.replication.plugin;

import com.phonepe.platform.es.replication.plugin.actions.changes.TransportGetChangesAction;
import com.phonepe.platform.es.replication.plugin.actions.index.CreateIndexAction;
import com.phonepe.platform.es.replication.plugin.actions.index.TransportCreateIndexAction;
import com.phonepe.platform.es.replication.plugin.actions.leases.RetainLatestCheckpointsAction;
import com.phonepe.platform.es.replication.plugin.actions.leases.TransportRetainLatestCheckpointsBroadcastAction;
import com.phonepe.platform.es.replication.plugin.actions.metadata.checkpoint.TransportFetchCheckpointsBroadcastAction;
import com.phonepe.platform.es.replication.plugin.actions.metadata.mappings.TransportUpdateMappingAction;
import com.phonepe.platform.es.replication.plugin.actions.metadata.mappings.UpdateMappingAction;
import com.phonepe.platform.es.replication.plugin.actions.replay.TransportReplayChangesAction;
import com.phonepe.platform.es.replication.plugin.actions.changes.GetChangesAction;
import com.phonepe.platform.es.replication.plugin.actions.metadata.indices.FetchIndexMetadataAction;
import com.phonepe.platform.es.replication.plugin.actions.metadata.indices.TransportFetchMetadataAction;
import com.phonepe.platform.es.replication.plugin.actions.metadata.checkpoint.FetchCheckpointsAction;
import com.phonepe.platform.es.replication.plugin.actions.replay.ReplayChangesAction;
import com.phonepe.platform.es.replication.plugin.actions.settings.TransportUpdateSettingAction;
import com.phonepe.platform.es.replication.plugin.actions.settings.UpdateSettingAction;
import com.phonepe.platform.es.replication.plugin.actions.stats.PluginStatsAction;
import com.phonepe.platform.es.replication.plugin.actions.stats.TransportPluginStatsAction;
import com.phonepe.platform.es.replication.plugin.client.ConnectorRestClient;
import com.phonepe.platform.es.replication.plugin.client.ConnectorRestClientImpl;
import com.phonepe.platform.es.replication.plugin.injection.ReplicationPluginModule;
import com.phonepe.platform.es.replication.plugin.rest.*;
import com.phonepe.platform.es.replication.plugin.settings.ConnectorTimeoutSettings;
import lombok.extern.slf4j.Slf4j;
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.client.Client;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.inject.Module;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.*;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexModule;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.EngineFactory;
import org.elasticsearch.index.shard.IndexEventListener;
import org.elasticsearch.indices.cluster.IndicesClusterStateService;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.EnginePlugin;
import org.elasticsearch.plugins.PersistentTaskPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.repositories.RepositoriesService;
import org.elasticsearch.rest.RestController;
import org.elasticsearch.rest.RestHandler;
import org.elasticsearch.script.ScriptService;
import org.elasticsearch.threadpool.ExecutorBuilder;
import org.elasticsearch.threadpool.FixedExecutorBuilder;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.watcher.ResourceWatcherService;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import java.util.*;
import java.util.function.Supplier;
import static com.phonepe.platform.es.replication.plugin.ReplicatorPluginSettings.*;

@Slf4j
public class ReplicationPlugin extends Plugin implements ActionPlugin, PersistentTaskPlugin, EnginePlugin {
    public static final String REPLICATOR_THREADPOOL_NAME = "es-replicator";
    private final int executorPoolSize;
    private final int executorPoolQueueSize;
    private final SetOnce<ConnectorTimeoutSettings> timeoutSettings = new SetOnce<>();
    private final SetOnce<ConnectorRestClient> connectorRestClient = new SetOnce<>();

    public ReplicationPlugin(Settings settings) {
        this.executorPoolSize = REPLICATION_EXECUTOR_POOL_SIZE.get(settings);
        this.executorPoolQueueSize = REPLICATION_EXECUTOR_QUEUE_SIZE.get(settings);
        this.timeoutSettings.set(new ConnectorTimeoutSettings(settings));
        this.connectorRestClient.set(new ConnectorRestClientImpl(timeoutSettings.get()));
        log.info("CCR Plugin enabled");
    }

    @Override
    public Collection<Object> createComponents(final Client client,
                                               final ClusterService clusterService,
                                               final ThreadPool threadPool,
                                               final ResourceWatcherService resourceWatcherService,
                                               final ScriptService scriptService,
                                               final NamedXContentRegistry xContentRegistry,
                                               final Environment environment,
                                               final NodeEnvironment nodeEnvironment,
                                               final NamedWriteableRegistry namedWriteableRegistry,
                                               final IndexNameExpressionResolver indexNameExpressionResolver,
                                               final Supplier<RepositoriesService> repositoriesServiceSupplier) {

        final ClusterSettings clusterSettings = clusterService.getClusterSettings();
        clusterSettings.addSettingsUpdateConsumer(CONNECTOR_CONNECT_TIMEOUT_MS,
                this.timeoutSettings.get()::updateConnectTimeout);
        clusterSettings.addSettingsUpdateConsumer(CONNECTOR_SOCKET_TIMEOUT_MS,
                this.timeoutSettings.get()::updateSocketTimeout);
        clusterSettings.addSettingsUpdateConsumer(CONNECTOR_CONNECTION_REQUEST_TIMEOUT_MS,
                this.timeoutSettings.get()::updateConnectionRequestTimeout);
        log.info("Registered dynamic settings listeners for connector timeout settings");
        return Collections.emptyList();
    }

    @Override
    public List<RestHandler> getRestHandlers(Settings settings,
                                             RestController restController,
                                             ClusterSettings clusterSettings,
                                             IndexScopedSettings indexScopedSettings,
                                             SettingsFilter settingsFilter,
                                             IndexNameExpressionResolver indexNameExpressionResolver,
                                             Supplier<DiscoveryNodes> nodesInCluster) {
        return Arrays.asList(
                new RestFetchIndexMetadata(settings, restController),
                new RestGetShardTranslogs(settings, restController),
                new RestReplayShardHistoryOperations(settings, restController),
                new RestFetchAndReplayTranslogs(settings, restController, connectorRestClient.get()),
                new RestFetchReplicationCheckpoints(settings, restController),
                new RestGetPluginStats(settings, restController),
                new RestUpdateMapping(settings, restController),
                new RestCreateIndex(settings, restController),
                new RestUpdateSettings(settings, restController),
                new RestAddRetentionLease(settings, restController),
                new RestRetainLatestSequences(settings, restController),
                new RestStoreTranslogs(settings, restController));
    }

    @Override
    public List<ActionHandler<? extends ActionRequest, ? extends ActionResponse>> getActions() {
        return Arrays.asList(
                new ActionHandler<>(GetChangesAction.INSTANCE, TransportGetChangesAction.class),
                new ActionHandler<>(ReplayChangesAction.INSTANCE, TransportReplayChangesAction.class),
                new ActionHandler<>(FetchIndexMetadataAction.INSTANCE, TransportFetchMetadataAction.class),
                new ActionHandler<>(FetchCheckpointsAction.INSTANCE, TransportFetchCheckpointsBroadcastAction.class),
                new ActionHandler<>(PluginStatsAction.INSTANCE, TransportPluginStatsAction.class),
                new ActionHandler<>(UpdateMappingAction.INSTANCE, TransportUpdateMappingAction.class),
                new ActionHandler<>(CreateIndexAction.INSTANCE, TransportCreateIndexAction.class),
                new ActionHandler<>(UpdateSettingAction.INSTANCE, TransportUpdateSettingAction.class),
                new ActionHandler<>(RetainLatestCheckpointsAction.INSTANCE, TransportRetainLatestCheckpointsBroadcastAction.class)
        );
    }

    @Override
    public Optional<EngineFactory> getEngineFactory(final IndexSettings indexSettings) {
        return Optional.of(ReplicationEngine::new);
    }

    @Override
    public List<ExecutorBuilder<?>> getExecutorBuilders(final Settings settings) {
        return Collections.singletonList(
                new FixedExecutorBuilder(settings, REPLICATOR_THREADPOOL_NAME, executorPoolSize, executorPoolQueueSize,
                        REPLICATOR_THREADPOOL_NAME));
    }

    @Override
    public Collection<Module> createGuiceModules() {
        return Collections.singletonList(new ReplicationPluginModule());
    }

    @Override
    public List<Setting<?>> getSettings() {
        return ReplicatorPluginSettings.getSettings();
    }

    @Override
    public void onIndexModule(IndexModule indexModule) {
        indexModule.addIndexEventListener(new IndexEventListener() {
            @Override
            public void afterIndexRemoved(Index index, IndexSettings indexSettings, IndicesClusterStateService.AllocatedIndices.IndexRemovalReason reason) {
                // No action required after index removal for the replication plugin.
                // The replication engine and associated resources are cleaned up automatically
                // by the ES node lifecycle; no explicit teardown is needed here.
            }
        });
    }
}
