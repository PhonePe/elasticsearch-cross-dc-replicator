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

import com.phonepe.platform.es.connector.source.controlplane.IndexResourceRegistry;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.AbstractModule;
import com.google.inject.Provides;
import com.google.inject.Scopes;
import com.google.inject.assistedinject.FactoryModuleBuilder;
import com.phonepe.plaftorm.es.replicator.commons.cluster.LeaderElector;
import com.phonepe.plaftorm.es.replicator.commons.cluster.ReplicationClusterController;
import com.phonepe.plaftorm.es.replicator.commons.job.Job;
import com.phonepe.plaftorm.es.replicator.commons.job.JobExecutor;
import com.phonepe.plaftorm.es.replicator.commons.queue.MessageQueue;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.source.config.AutoFollowTaskConfig;
import com.phonepe.platform.es.connector.source.config.IndexReplicationPattern;
import com.phonepe.platform.es.connector.source.config.MetadataReplicationTaskConfig;
import com.phonepe.platform.es.connector.source.config.ShardReplicationTaskConfig;
import com.phonepe.platform.es.connector.source.config.ShardRetentionLeaseMonitorTaskConfig;
import com.phonepe.platform.es.connector.source.config.ShardRetentionLeaseRenewalTaskConfig;
import com.phonepe.platform.es.connector.source.factories.IndexReplicationTaskFactory;
import com.phonepe.platform.es.connector.source.factories.ShardReplicationTaskFactory;
import com.phonepe.platform.es.connector.source.factories.ShardRetentionLeaseMonitorTaskFactory;
import com.phonepe.platform.es.connector.source.factories.ShardRetentionLeaseRenewalTaskFactory;
import com.phonepe.platform.es.connector.source.managers.SourceReplicationManager;
import com.phonepe.platform.es.connector.source.managers.impl.SourceReplicationManagerImpl;
import com.phonepe.platform.es.connector.source.store.InMemIndexMetadataStoreImpl;
import com.phonepe.platform.es.connector.source.store.IndexMetadataStore;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpointStore;
import com.phonepe.platform.es.connector.source.tasks.IndexReplicationTask;
import com.phonepe.platform.es.connector.source.tasks.ShardReplicationTask;
import com.phonepe.platform.es.connector.source.tasks.ShardRetentionLeaseRenewalTask;
import com.phonepe.platform.es.connector.source.tasks.ShardRetentionLeaseMonitorTask;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.metadata.Metadata;
import java.util.concurrent.Executors;
import jakarta.inject.Singleton;

abstract class ESSourceConnectorModule extends AbstractModule {

    @Override
    public void configure() {
        install(new FactoryModuleBuilder()
                .implement(Job.class, IndexReplicationTask.class)
                .build(IndexReplicationTaskFactory.class));

        install(new FactoryModuleBuilder()
                .implement(Job.class, ShardReplicationTask.class)
                .build(ShardReplicationTaskFactory.class));

        install(new FactoryModuleBuilder()
                .implement(Job.class, ShardRetentionLeaseMonitorTask.class)
                .build(ShardRetentionLeaseMonitorTaskFactory.class));

        install(new FactoryModuleBuilder()
                .implement(Job.class, ShardRetentionLeaseRenewalTask.class)
                .build(ShardRetentionLeaseRenewalTaskFactory.class));

        bind(SourceReplicationManager.class)
                .to(SourceReplicationManagerImpl.class)
                .in(Scopes.SINGLETON);

        bind(IndexMetadataStore.class)
                .to(InMemIndexMetadataStoreImpl.class)
                .in(Scopes.SINGLETON);
    }


    @Provides
    @Singleton
    public JobExecutor<Void> jobExecutor() {
        return new JobExecutor<>(Executors.newCachedThreadPool());
    }

    public abstract ShardReplicationCheckpointStore provideTranslogCheckpointStore();


    public abstract MessageQueue<TranslogChanges> provideChangeEventSink();

    public abstract MessageQueue<Metadata> provideMetadataMessagesSink();

    public abstract ESClient getEsClient();

    protected abstract ReplicationClusterController replicationClusterController();

    protected abstract AutoFollowTaskConfig autoFollowTaskPollConfig();

    protected abstract ShardReplicationTaskConfig shardReplicationTaskConfig();

    protected abstract ShardRetentionLeaseMonitorTaskConfig shardRetentionLeaseMonitorTaskConfig();

    protected abstract ShardRetentionLeaseRenewalTaskConfig shardRetentionLeaseRenewalTaskConfig();

    protected abstract MetadataReplicationTaskConfig metadataPollConfig();

    protected abstract IndexReplicationPattern indexReplicationPatternConfig();

    protected abstract LeaderElector metadataPollerTaskElector();

    protected abstract ReplicatorClusterInfo replicatorClusterInfo();

    protected abstract ObjectMapper provideObjectMapper();

    protected abstract SourceConnectorConfig provideSourceConnectorConfig();

    protected abstract IndexResourceRegistry provideIndexResourceRegistry();

    protected abstract String provideWorkerId();
}
