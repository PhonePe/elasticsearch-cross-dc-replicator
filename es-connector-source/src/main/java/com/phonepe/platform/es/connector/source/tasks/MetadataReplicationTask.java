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

package com.phonepe.platform.es.connector.source.tasks;

import com.codahale.metrics.MetricRegistry;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.phonepe.plaftorm.es.replicator.commons.job.JobContext;
import com.phonepe.plaftorm.es.replicator.commons.job.JobResponseCombiner;
import com.phonepe.plaftorm.es.replicator.commons.job.PollingJob;
import com.phonepe.plaftorm.es.replicator.commons.job.PollingJobType;
import com.phonepe.plaftorm.es.replicator.commons.queue.MessageQueue;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.source.Utils;
import com.phonepe.platform.es.connector.source.config.IndexReplicationPattern;
import com.phonepe.platform.es.connector.source.config.MetadataReplicationTaskConfig;
import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import com.phonepe.platform.es.connector.source.managers.SourceReplicationManager;
import com.phonepe.platform.es.connector.source.managers.TasksManager;
import com.phonepe.platform.es.connector.source.store.IndexMetadataStore;
import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import com.phonepe.platform.es.replicator.models.FetchIndicesMetadataRequest;
import com.phonepe.platform.es.replicator.models.GetIndexAndShardsMetadataResponse;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.exceptions.ReplicatorError;
import com.phonepe.platform.es.replicator.models.metadata.Metadata;
import com.phonepe.platform.es.replicator.models.metadata.impl.IndexMetadata;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import com.phonepe.platform.es.replicator.models.replication.ReplicationAction;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;
import lombok.val;


@Slf4j
@Singleton
public class MetadataReplicationTask extends PollingJob<Void> {

    private final ESClient sourceEsClient;

    private final MessageQueue<Metadata> metadataMessageSink;
    private final IndexMetadataStore indexMetadataStore;

    private final IndexReplicationPattern indexReplicationPattern;
    private boolean lastPublishSuccessful = false;
    private final SourceEventsPublisher sourceEventsPublisher;
    private ScheduledFuture<?> fullMetadataPublishScheduleFuture;
    private final MetadataReplicationTaskConfig taskConfig;
    private final SourceReplicationManager sourceReplicationManager;
    private final TasksManager tasksManager;

    @Inject
    @Builder
    public MetadataReplicationTask(final ESClient sourceEsClient,
                                   final MessageQueue<Metadata> metadataMessageSink,
                                   final MetadataReplicationTaskConfig taskConfig,
                                   final MetricRegistry metricRegistry,
                                   final IndexMetadataStore indexMetadataStore,
                                   final ReplicatorClusterInfo replicatorClusterInfo,
                                   final IndexReplicationPattern indexReplicationPattern,
                                   final SourceEventsPublisher sourceEventsPublisher,
                                   final SourceReplicationManager sourceReplicationManager,
                                   final TasksManager tasksManager) {
        super(PollingJobType.META_DATA, taskConfig.getPollConfig(), metricRegistry, replicatorClusterInfo);
        this.taskConfig = taskConfig;
        this.sourceEsClient = sourceEsClient;
        this.metadataMessageSink = metadataMessageSink;
        this.indexMetadataStore = indexMetadataStore;
        this.indexReplicationPattern = indexReplicationPattern;
        this.sourceEventsPublisher = sourceEventsPublisher;
        this.sourceReplicationManager = sourceReplicationManager;
        this.tasksManager = tasksManager;
    }

    @Override
    public String jobId() {
        return MetadataReplicationTask.class.getSimpleName();
    }

    @Override
    public void init() {
        int jitter = ThreadLocalRandom.current().nextInt(0, taskConfig.getJitterMaxIntervalInSeconds()); //NOSONAR - non-security-sensitive scheduling jitter does not require a cryptographic PRNG
        fullMetadataPublishScheduleFuture = Executors.newSingleThreadScheduledExecutor()
                .scheduleWithFixedDelay(this::publishFullMetadata,
                        (long) taskConfig.getFullMetadataPushIntervalInSeconds() + jitter,
                        (long) taskConfig.getFullMetadataPushIntervalInSeconds() + jitter,
                        TimeUnit.SECONDS);

        sourceReplicationManager.getOnConnectorStateChange()
                .connect(command -> {
                    if (command.getState().equals(ReplicationAction.STOP)) {
                        log.info("Connector was stopped... stopping {}", this.jobId());
                        cancel();
                    }
                });
    }

    @Override
    public void cancel() {
        fullMetadataPublishScheduleFuture.cancel(true);
        tasksManager.cancel(this.jobId());
    }

    @Override
    public int poll(final JobContext<Void> context, final JobResponseCombiner<Void> responseCombiner) {
        try {
            GetIndexAndShardsMetadataResponse metadataResponse = sourceEsClient.getIndexAndShardsMetadata(FetchIndicesMetadataRequest.builder()
                    .build());
            List<Metadata> changedMetadatas = metadataResponse.getIndexMetadatas().stream()
                    .filter(this::shouldPublishMetadata)
                    .filter(indexMetadata -> Utils.matchesPattern(indexMetadata, indexReplicationPattern.getPattern()))
                    .filter(indexMetadata -> Utils.doesNotMatchesPattern(indexMetadata, indexReplicationPattern.getExcludePatterns()))
                    .map(metadata -> IndexMetadata.builder()
                            .indexMetadata(metadata)
                            .build())
                    .peek(sourceEventsPublisher::fireMetadataChangedEvent)
                    .collect(Collectors.toList());

            if (!changedMetadatas.isEmpty()) {
                log.info("Metadata sync required {}", changedMetadatas);
                val result = metadataMessageSink.writeBatch(changedMetadatas, this.getClass().getSimpleName());
                log.debug("Metadata publish result {} for {}", result, changedMetadatas);
                lastPublishSuccessful = result.isSuccess();
            }

            metadataResponse.getIndexMetadatas().forEach(indexMetadataStore::save);

            return 0;
        } catch (Exception e) {
            log.error("Error replicating es metadata", e);
            throw ReplicatorError.propagate(e);
        }
    }

    private boolean shouldPublishMetadata(EsIndexMetadata indexMetadata) {
        /*
        cases:
        1. no metadata object present in the store -> metadata changed
        2. if object is present in the store and is equal to the incoming -> nothing changed
        3. if object is present in the store and object comparison failed -> metadata changed
         */
        return !lastPublishSuccessful
        || indexMetadataStore.getByIndexUUID(indexMetadata.getIndexUUID())
                .map(stored -> !stored.equals(indexMetadata))
                .orElse(true);
    }

    private void publishFullMetadata() {
        try {
            GetIndexAndShardsMetadataResponse metadataResponse = sourceEsClient.getIndexAndShardsMetadata(FetchIndicesMetadataRequest.builder()
                    .build());
            List<Metadata> changedMetadatas = metadataResponse.getIndexMetadatas().stream()
                    .filter(indexMetadata -> Utils.matchesPattern(indexMetadata, indexReplicationPattern.getPattern()))
                    .filter(indexMetadata -> Utils.doesNotMatchesPattern(indexMetadata,
                            indexReplicationPattern.getExcludePatterns()))
                    .map(metadata -> IndexMetadata.builder()
                            .indexMetadata(metadata)
                            .build())
                    .collect(Collectors.toList());


            val result = metadataMessageSink.writeBatch(changedMetadatas, this.getClass().getSimpleName());
            log.info("Metadata publish result {} for {}", result, changedMetadatas);
        } catch (Exception e) {
            log.error("Error replicating ES metadata", e);
        }
    }
}
