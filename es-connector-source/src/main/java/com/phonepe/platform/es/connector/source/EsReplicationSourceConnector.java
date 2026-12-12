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

package com.phonepe.platform.es.connector.source;

import static com.phonepe.platform.es.connector.source.InjectionKeys.METADATA_POLLER_TASK_LEADER_ELECTOR;

import com.codahale.metrics.MetricRegistry;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Provides;
import com.phonepe.plaftorm.es.replicator.commons.cluster.LeaderElector;
import com.phonepe.plaftorm.es.replicator.commons.cluster.ReplicationClusterController;
import com.phonepe.plaftorm.es.replicator.commons.lifecycle.ManagedComponentsRunner;
import com.phonepe.plaftorm.es.replicator.commons.queue.MessageQueue;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.source.checkpoint.CheckpointFlushStrategy;
import com.phonepe.platform.es.connector.source.checkpoint.config.ReplicationCheckpointFlushStrategyConfig;
import com.phonepe.platform.es.connector.source.checkpoint.config.impl.AlwaysCheckpointFlushStrategyConfig;
import com.phonepe.platform.es.connector.source.checkpoint.config.impl.FlushPeriodicallyStrategyConfig;
import com.phonepe.platform.es.connector.source.checkpoint.config.impl.NOOPCheckpointFlushStrategyConfig;
import com.phonepe.platform.es.connector.source.checkpoint.impl.FlushAlwaysStrategy;
import com.phonepe.platform.es.connector.source.checkpoint.impl.FlushPeriodicallyStrategy;
import com.phonepe.platform.es.connector.source.checkpoint.impl.NOOPCheckpointFlushStrategy;
import com.phonepe.platform.es.connector.source.config.IndexReplicationPattern;
import com.phonepe.platform.es.connector.source.config.MetadataReplicationTaskConfig;
import com.phonepe.platform.es.connector.source.config.AutoFollowTaskConfig;
import com.phonepe.platform.es.connector.source.config.ShardReplicationTaskConfig;
import com.phonepe.platform.es.connector.source.config.ShardRetentionLeaseMonitorTaskConfig;
import com.phonepe.platform.es.connector.source.config.ShardRetentionLeaseRenewalTaskConfig;
import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import com.phonepe.platform.es.connector.source.managers.SourceReplicationManager;
import com.phonepe.platform.es.connector.source.managers.TasksManager;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpointStore;
import com.phonepe.platform.es.connector.source.tasks.AutoFollowTask;
import com.phonepe.platform.es.connector.source.controlplane.IndexResourceRegistry;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.metadata.Metadata;

import javax.inject.Named;
import javax.inject.Singleton;

import lombok.Builder;
import lombok.Getter;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;


@Slf4j
public class EsReplicationSourceConnector {
    private final ManagedComponentsRunner managedComponentsRunner;
    private final Injector injector;
    @Getter
    private final String workerId;

    @Builder
    public EsReplicationSourceConnector(
            @NonNull final ShardReplicationCheckpointStore shardReplicationCheckpointStore,
            @NonNull final MessageQueue<TranslogChanges> changeEventsMessageQueue,
            @NonNull final ESClient esClient,
            @NonNull final ReplicationClusterController replicationClusterController,
            @NonNull final MessageQueue<Metadata> metadataMessageQueue,
            @NonNull final MetricRegistry metricRegistry,
            @NonNull final SourceConnectorConfig sourceConnectorConfig,
            @NonNull final LeaderElector metadataPollerTaskElector,
            @NonNull final ReplicatorClusterInfo replicatorClusterInfo,
            @NonNull final ObjectMapper objectMapper,
            @NonNull final SourceEventsPublisher sourceEventsPublisher,
            @NonNull final IndexResourceRegistry indexResourceRegistry,
            @NonNull final String workerId) {

        this.workerId = workerId;
        log.info("Worker ID: {}", this.workerId);

        final String wId = this.workerId;

        this.injector = Guice.createInjector(new ESSourceConnectorModule() {
            @Provides
            @Singleton
            @Override
            public ShardReplicationCheckpointStore provideTranslogCheckpointStore() {
                return shardReplicationCheckpointStore;
            }

            @Provides
            @Singleton
            @Override
            public MessageQueue<TranslogChanges> provideChangeEventSink() {
                return changeEventsMessageQueue;
            }

            @Provides
            @Singleton
            @Override
            public MessageQueue<Metadata> provideMetadataMessagesSink() {
                return metadataMessageQueue;
            }

            @Provides
            @Singleton
            @Override
            public ESClient getEsClient() {
                return esClient;
            }

            @Provides
            @Singleton
            @Override
            protected ReplicationClusterController replicationClusterController() {
                return replicationClusterController;
            }

            @Provides
            @Singleton
            @Override
            protected AutoFollowTaskConfig autoFollowTaskPollConfig() {
                return sourceConnectorConfig.getTasksConfig().getAutoFollowTaskConfig();
            }

            @Provides
            @Singleton
            @Override
            protected ShardReplicationTaskConfig shardReplicationTaskConfig() {
                return sourceConnectorConfig.getTasksConfig().getShardReplicationTaskConfig();
            }

            @Provides
            @Singleton
            @Override
            protected ShardRetentionLeaseMonitorTaskConfig shardRetentionLeaseMonitorTaskConfig() {
                final ShardRetentionLeaseMonitorTaskConfig config =
                        sourceConnectorConfig.getTasksConfig().getShardRetentionLeaseMonitorTaskConfig();
                return config != null ? config : ShardRetentionLeaseMonitorTaskConfig.createDefaultLeaseMonitorConfigs();
            }

            @Provides
            @Singleton
            @Override
            protected ShardRetentionLeaseRenewalTaskConfig shardRetentionLeaseRenewalTaskConfig() {
                final ShardRetentionLeaseRenewalTaskConfig config =
                        sourceConnectorConfig.getTasksConfig().getShardRetentionLeaseRenewalTaskConfig();
                return config != null ? config : ShardRetentionLeaseRenewalTaskConfig.createDefault();
            }

            @Provides
            @Singleton
            @Override
            protected MetadataReplicationTaskConfig metadataPollConfig() {
                return sourceConnectorConfig.getTasksConfig().getMetadataReplicationTaskConfig();
            }

            @Provides
            @Singleton
            @Override
            protected IndexReplicationPattern indexReplicationPatternConfig() {
                return sourceConnectorConfig.getTasksConfig().getIndexPattern();
            }

            @Override
            @Provides
            @Singleton
            @Named(METADATA_POLLER_TASK_LEADER_ELECTOR)
            protected LeaderElector metadataPollerTaskElector() {
                return metadataPollerTaskElector;
            }

            @Override
            @Provides
            @Singleton
            protected ReplicatorClusterInfo replicatorClusterInfo() {
                return replicatorClusterInfo;
            }

            @Override
            protected ObjectMapper provideObjectMapper() {
                return objectMapper;
            }

            @Provides
            @Singleton
            public MetricRegistry provideMetricRegistry() {
                return metricRegistry;
            }

            @Provides
            public CheckpointFlushStrategy provideCheckpointFlushStrategy(ShardReplicationCheckpointStore store) {
                return createCheckpointFlushStrategy(store, sourceConnectorConfig);
            }

            @Provides
            @Singleton
            public SourceEventsPublisher provideSourceEventsPublisher() {
                return sourceEventsPublisher;
            }

            @Provides
            @Singleton
            @Override
            protected IndexResourceRegistry provideIndexResourceRegistry() {
                return indexResourceRegistry;
            }

            @Provides
            @Singleton
            @Override
            protected SourceConnectorConfig provideSourceConnectorConfig() {
                return sourceConnectorConfig;
            }

            @Provides
            @Singleton
            @Override
            @Named("workerId")
            protected String provideWorkerId() {
                return wId;
            }
        });

        managedComponentsRunner = new ManagedComponentsRunner(injector, "com.phonepe.platform.es.connector.source");
        managedComponentsRunner.manage(replicationClusterController);
    }

    public SourceReplicationManager getReplicationManager() {
        return injector.getInstance(SourceReplicationManager.class);
    }

    public void start() {
        managedComponentsRunner.start();
    }

    public void stop() {
        final TasksManager tasksManager = injector.getInstance(TasksManager.class);
        tasksManager.shutdown();

        managedComponentsRunner.stop();
    }

    private static CheckpointFlushStrategy createCheckpointFlushStrategy(final ShardReplicationCheckpointStore store,
                                                                         final SourceConnectorConfig sourceConnectorConfig) {
        return sourceConnectorConfig.getReplicationCheckpointFlushStrategyConfig().accept(new ReplicationCheckpointFlushStrategyConfig.Visitor<CheckpointFlushStrategy>() {
            @Override
            public CheckpointFlushStrategy visit(final FlushPeriodicallyStrategyConfig config) {
                return new FlushPeriodicallyStrategy(store, config);
            }

            @Override
            public CheckpointFlushStrategy visit(final NOOPCheckpointFlushStrategyConfig config) {
                return new NOOPCheckpointFlushStrategy();
            }

            @Override
            public CheckpointFlushStrategy visit(final AlwaysCheckpointFlushStrategyConfig config) {
                return new FlushAlwaysStrategy(store);
            }
        });
    }
}
