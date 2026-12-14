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

package com.phonepe.platform.es.connector.sink;

import com.codahale.metrics.MetricRegistry;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Provides;
import com.phonepe.plaftorm.es.replicator.commons.cluster.LeaderElector;
import com.phonepe.plaftorm.es.replicator.commons.cluster.ReplicationClusterController;
import com.phonepe.plaftorm.es.replicator.commons.lifecycle.ManagedComponentsRunner;
import com.phonepe.plaftorm.es.replicator.commons.queue.MessageQueueConsumer;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.sink.config.TranslogChangesStreamProcessorConfig;
import com.phonepe.platform.es.connector.sink.events.SinkEventsPublisher;
import com.phonepe.platform.es.connector.sink.factories.TranslogChangesQueueConsumerFactory;
import com.phonepe.platform.es.connector.sink.injection.EsSinkConnectorModule;
import com.phonepe.platform.es.connector.sink.injection.EsSinkConnectorProvidedDepsModule;
import com.phonepe.platform.es.connector.sink.managers.ReplicationManager;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.metadata.Metadata;
import lombok.Builder;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import javax.inject.Named;
import javax.inject.Singleton;

@Slf4j
public class EsReplicationSinkConnector {
    private final ManagedComponentsRunner managedComponentsRunner;

    private final Injector injector;

    @Builder
    public EsReplicationSinkConnector(@NonNull final ESClient esClient,
                                      @NonNull final ESClient sourceEsClient,
                                      @NonNull final ReplicationClusterController replicationClusterController,
                                      @NonNull final MessageQueueConsumer<Metadata> metadataMessageQueueConsumer,
                                      @NonNull final SinkConnectorConfig sinkConnectorConfig,
                                      @NonNull final TranslogChangesQueueConsumerFactory translogChangesQueueConsumerFactory,
                                      @NonNull final MetricRegistry metricRegistry,
                                      @NonNull final SinkEventsPublisher sinkEventsPublisher,
                                      @NonNull final ReplicatorClusterInfo replicatorClusterInfo,
                                      @NonNull final ObjectMapper objectMapper,
                                      @NonNull final LeaderElector leaderElector,
                                      @NonNull final String serverUrl) {

        this.injector = Guice.createInjector(
                providedDependenciesModule(
                        esClient,
                        sourceEsClient,
                        replicationClusterController,
                        metadataMessageQueueConsumer,
                        sinkConnectorConfig,
                        translogChangesQueueConsumerFactory,
                        metricRegistry, sinkEventsPublisher, replicatorClusterInfo,
                        objectMapper,
                        leaderElector,
                        serverUrl),
                new EsSinkConnectorModule());

        managedComponentsRunner = new ManagedComponentsRunner(injector, "com.phonepe.platform.es.connector.sink");
        managedComponentsRunner.manage(replicationClusterController);
    }

    public void start() {
        managedComponentsRunner.start();
    }

    public void stop() {
        managedComponentsRunner.stop();
        try {
            injector.getInstance(LeaderElector.class).stop();
        } catch (Exception e) {
            log.warn("Error stopping leader elector", e);
        }
    }


    @SuppressWarnings("java:S107") // Method has 12 parameters (max allowed is 7)
    private static EsSinkConnectorProvidedDepsModule providedDependenciesModule(
            final ESClient esClient,
            final ESClient sourceEsClient,
            final ReplicationClusterController replicationClusterController,
            final MessageQueueConsumer<Metadata> metadataMessageQueueConsumer,
            final SinkConnectorConfig sinkConnectorConfig,
            final TranslogChangesQueueConsumerFactory translogChangesQueueConsumerFactory,
            final MetricRegistry metricRegistry,
            final SinkEventsPublisher sinkEventsPublisher,
            final ReplicatorClusterInfo replicatorClusterInfo,
            final ObjectMapper objectMapper,
            final LeaderElector leaderElector,
            final String serverUrl) {
        return new EsSinkConnectorProvidedDepsModule() {

            @Provides
            @Singleton
            @Override
            protected MessageQueueConsumer<Metadata> provideMetadataMessagesConsumer() {
                return metadataMessageQueueConsumer;
            }

            @Provides
            @Singleton
            @Override
            protected ESClient provideFollowerEsClient() {
                return esClient;
            }

            @Provides
            @Singleton
            @Named("sourceEsClient")
            protected ESClient provideSourceEsClient() {
                return sourceEsClient;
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
            protected LeaderElector leaderElector() {
                return leaderElector;
            }

            @Provides
            @Singleton
            @Override
            protected TranslogChangesQueueConsumerFactory provideTranslogChangesQueueConsumerFactory() {
                return translogChangesQueueConsumerFactory;
            }

            @Override
            @Provides
            @Singleton
            protected SinkConnectorConfig provideSinkConnectorConfig() {
                return sinkConnectorConfig;
            }

            @Override
            protected ObjectMapper provideObjectMapper() {
                return objectMapper;
            }

            @Provides
            @Singleton
            public TranslogChangesStreamProcessorConfig provideTranslogChangesStreamProcessorConfig() {
                return sinkConnectorConfig.getTranslogChangesStreamProcessorConfig();
            }

            @Provides
            @Singleton
            public TranslogChangesStreamProcessorConfig.TranslogChangesReplayConfig provideTranslogReplayConfig() {
                return sinkConnectorConfig.getTranslogChangesStreamProcessorConfig().getReplayConfig();
            }

            @Provides
            @Singleton
            public MetricRegistry provideMetricRegistry(){
                return metricRegistry;
            }

            @Provides
            @Singleton
            private SinkEventsPublisher provideEventHandler(){
                return sinkEventsPublisher;
            }

            @Provides
            @Singleton
            private ReplicatorClusterInfo provideReplicatorClusterInfo(){
                return replicatorClusterInfo;
            }

            @Provides
            @Singleton
            @Named("serverUrl")
            private String provideServerUrl() {
                return serverUrl;
            }
        };
    }

    public ReplicationManager getReplicationManager() {
        return injector.getInstance(ReplicationManager.class);
    }

}
