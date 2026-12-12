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
import com.phonepe.platform.es.replication.plugin.injection.PluginProvider;
import com.phonepe.platform.es.replication.plugin.client.ConnectorRestClient;
import com.phonepe.platform.es.replication.plugin.client.ConnectorRestClientImpl;
import com.phonepe.platform.es.replication.plugin.rest.*;
import java.util.function.Predicate;
import com.phonepe.platform.es.replication.plugin.settings.ConnectorTimeoutSettings;
import lombok.extern.slf4j.Slf4j;
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.*;
import org.elasticsearch.common.util.concurrent.EsExecutors.TaskTrackingConfig;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexModule;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.EngineFactory;
import org.elasticsearch.index.shard.IndexEventListener;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.cluster.IndicesClusterStateService;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.EnginePlugin;
import org.elasticsearch.plugins.PersistentTaskPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestController;
import org.elasticsearch.rest.RestHandler;
import org.elasticsearch.threadpool.ExecutorBuilder;
import org.elasticsearch.threadpool.FixedExecutorBuilder;

import java.util.*;
import java.util.function.Supplier;
import static com.phonepe.platform.es.replication.plugin.ReplicatorPluginSettings.*;

@Slf4j
public class ReplicationPlugin extends Plugin implements ActionPlugin, PersistentTaskPlugin, EnginePlugin {
    public static final String REPLICATOR_THREADPOOL_NAME = "es_replicator";
    public static final String GET_CHANGE_THREADPOOL_NAME = "get_changes";
    public static final String FETCH_METADATA_THREADPOOL_NAME = "fetch_metadata";
    public static final String LEASE_ACQUIRER_THREADPOOL_NAME = "lease_acquirer";

    private final SetOnce<ClusterService> clusterService = new SetOnce<>();
    private final SetOnce<IndicesService> indicesService = new SetOnce<>();
    private final SetOnce<ConnectorTimeoutSettings> timeoutSettings = new SetOnce<>();
    private final SetOnce<ConnectorRestClient> connectorRestClient = new SetOnce<>();

    public ReplicationPlugin(Settings settings) {
        this.timeoutSettings.set(new ConnectorTimeoutSettings(settings));
        this.connectorRestClient.set(new ConnectorRestClientImpl(timeoutSettings.get()));
        log.info("CCR Plugin enabled");
    }

    @Override
    public Collection<?> createComponents(PluginServices services) {
        this.clusterService.set(services.clusterService());
        this.indicesService.set(services.indicesService());
        final ClusterSettings clusterSettings = clusterService.get().getClusterSettings();
        clusterSettings.addSettingsUpdateConsumer(CONNECTOR_CONNECT_TIMEOUT_MS,
                this.timeoutSettings.get()::updateConnectTimeout);
        clusterSettings.addSettingsUpdateConsumer(CONNECTOR_SOCKET_TIMEOUT_MS,
                this.timeoutSettings.get()::updateSocketTimeout);
        clusterSettings.addSettingsUpdateConsumer(CONNECTOR_CONNECTION_REQUEST_TIMEOUT_MS,
                this.timeoutSettings.get()::updateConnectionRequestTimeout);
        log.info("Registered dynamic settings listeners for connector timeout settings");

        final PluginProvider pluginProvider = new PluginProvider();
        return List.of(pluginProvider);
    }

    @Override
    public List<RestHandler> getRestHandlers(Settings settings,
                                             NamedWriteableRegistry namedWriteableRegistry,
                                             RestController restController,
                                             ClusterSettings clusterSettings,
                                             IndexScopedSettings indexScopedSettings,
                                             SettingsFilter settingsFilter,
                                             IndexNameExpressionResolver indexNameExpressionResolver,
                                             Supplier<DiscoveryNodes> nodesInCluster,
                                             Predicate<NodeFeature> clusterSupportsFeature) {
        return Arrays.asList(
                new RestFetchIndexMetadata(settings, restController),
                new RestGetShardTranslogs(settings, restController),
                new RestReplayShardHistoryOperations(clusterService.get()),
                new RestFetchAndReplayTranslogs(settings, restController, connectorRestClient.get(), clusterService.get()),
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
        return List.of(
            createExecutorBuilder(settings, REPLICATOR_THREADPOOL_NAME,
                ReplicatorPluginSettings.REPLICATION_EXECUTOR_POOL_SIZE,
                ReplicatorPluginSettings.REPLICATION_EXECUTOR_QUEUE_SIZE),

            createExecutorBuilder(settings, GET_CHANGE_THREADPOOL_NAME,
                ReplicatorPluginSettings.GET_CHANGES_EXECUTOR_POOL_SIZE,
                ReplicatorPluginSettings.GET_CHANGES_EXECUTOR_QUEUE_SIZE),

            createExecutorBuilder(settings, FETCH_METADATA_THREADPOOL_NAME,
                ReplicatorPluginSettings.FETCH_METADATA_EXECUTOR_POOL_SIZE,
                ReplicatorPluginSettings.FETCH_METADATA_EXECUTOR_QUEUE_SIZE),

            createExecutorBuilder(settings, LEASE_ACQUIRER_THREADPOOL_NAME,
                ReplicatorPluginSettings.LEASE_ACQUIRER_EXECUTOR_POOL_SIZE,
                ReplicatorPluginSettings.LEASE_ACQUIRER_EXECUTOR_QUEUE_SIZE)
        );
    }

    private FixedExecutorBuilder createExecutorBuilder(
            Settings settings,
            String threadPoolName,
            Setting<Integer> poolSizeSetting,
            Setting<Integer> queueSizeSetting) {

        int poolSize = poolSizeSetting.get(settings);
        int queueSize = queueSizeSetting.get(settings);

        log.info("Initializing {}  thread pool with pool size: {} and queue size: {}",
                threadPoolName, poolSize, queueSize);

        return new FixedExecutorBuilder(
                settings,
                threadPoolName,
                poolSize,
                queueSize,
                threadPoolName,
                TaskTrackingConfig.DEFAULT);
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
