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
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.source.Utils;
import com.phonepe.platform.es.connector.source.config.AutoFollowTaskConfig;
import com.phonepe.platform.es.connector.source.config.IndexReplicationPattern;
import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import com.phonepe.platform.es.connector.source.factories.IndexReplicationTaskFactory;
import com.phonepe.platform.es.connector.source.managers.SourceReplicationManager;
import com.phonepe.platform.es.connector.source.managers.TasksManager;
import com.phonepe.platform.es.connector.source.models.IndexReplicateRequest;
import com.phonepe.platform.es.connector.source.controlplane.IndexResourceRegistry;
import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import com.phonepe.platform.es.replicator.models.FetchIndicesMetadataRequest;
import com.phonepe.platform.es.replicator.models.GetIndexAndShardsMetadataResponse;
import com.phonepe.platform.es.replicator.models.ShardId;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.replication.ReplicationAction;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import jakarta.inject.Named;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

@Slf4j
@Singleton
public class AutoFollowTask extends PollingJob<Void> {
    private final ESClient leaderEsClient;
    private final TasksManager tasksManager;
    private final IndexReplicationTaskFactory replicationTaskFactory;
    private final SourceReplicationManager sourceReplicationManager;
    private final IndexReplicationPattern indexReplicationPattern;
    private final SourceEventsPublisher sourceEventsPublisher;
    private final IndexResourceRegistry indexResourceRegistry;
    private final String workerId;

    @Inject
    @SuppressWarnings("java:S107") // Constructor has 11 parameters (max allowed is 7)
    public AutoFollowTask(final ESClient leaderEsClient,
                          final IndexReplicationTaskFactory replicationTaskFactory,
                          final AutoFollowTaskConfig autoFollowTaskConfig,
                          final TasksManager tasksManager,
                          final SourceReplicationManager sourceReplicationManager,
                          final MetricRegistry metricRegistry,
                          final IndexReplicationPattern indexReplicationPattern,
                          final ReplicatorClusterInfo replicatorClusterInfo,
                          final SourceEventsPublisher sourceEventsPublisher,
                          final IndexResourceRegistry indexResourceRegistry,
                          @Named("workerId") final String workerId) {
        super(PollingJobType.AUTO_FOLLOW, autoFollowTaskConfig.getPollConfig(), metricRegistry, replicatorClusterInfo);
        this.leaderEsClient = leaderEsClient;
        this.tasksManager = tasksManager;
        this.replicationTaskFactory = replicationTaskFactory;
        this.sourceReplicationManager = sourceReplicationManager;
        this.indexReplicationPattern = indexReplicationPattern;
        this.sourceEventsPublisher = sourceEventsPublisher;
        this.indexResourceRegistry = indexResourceRegistry;
        this.workerId = workerId;
    }

    @Override
    public String jobId() {
        return this.getClass().getSimpleName();
    }

    @Override
    public void init() {
        sourceReplicationManager.getOnConnectorStateChange()
                .connect(command -> {
                    if (command.getState().equals(ReplicationAction.STOP)) {
                        log.info("Connector stopped — AutoFollowTask will not process further assignments");
                        tasksManager.cancel(jobId());
                    }
                });
    }

    @Override
    public int poll(final JobContext<Void> context, final JobResponseCombiner<Void> responseCombiner) {
        try {
            FetchIndicesMetadataRequest request = FetchIndicesMetadataRequest.builder().build();
            GetIndexAndShardsMetadataResponse response = leaderEsClient.getIndexAndShardsMetadata(request);

            final List<EsIndexMetadata> esIndicesMetadata = response.getIndexMetadatas().stream()
                    .filter(im -> IndexMetadata.State.OPEN.name().equals(im.getState()))
                    .filter(im -> Utils.matchesPattern(im, indexReplicationPattern.getPattern()))
                    .filter(im -> Utils.doesNotMatchesPattern(im, indexReplicationPattern.getExcludePatterns()))
                    .collect(Collectors.toList());

            boolean updated = indexResourceRegistry.updateHelixResources(esIndicesMetadata);
            log.info("Helix resources updated: {} for worker: {}", updated, workerId);

            final Set<ShardId> helixAssignedShardIds = indexResourceRegistry.getAssignedShardIds();

            if (helixAssignedShardIds.isEmpty()) {
                log.debug("No Helix assignments yet for worker '{}'.", workerId);
                return 0;
            }

            esIndicesMetadata.stream()
                    .map(indexMetadata -> buildReplicateRequest(indexMetadata, helixAssignedShardIds))
                    .forEach(this::handleIndexReplication);
        } catch (Exception e) {
            sourceEventsPublisher.fireAutoFollowErrorEvent(e, context.getJobId());
            log.error("Error polling index shard meta for {}", context.getJobId(), e);
        }
        return 0;
    }


    private IndexReplicateRequest buildReplicateRequest(final EsIndexMetadata indexMetadata,
                                                        final Set<ShardId> allAssignedShardIds) {
        Set<ShardId> indexShardIds = allAssignedShardIds.stream()
                .filter(sid -> sid.getIndexName().equals(indexMetadata.getIndexName()))
                .collect(Collectors.toSet());
        return IndexReplicateRequest.builder()
                .currentNodeId(workerId)
                .indexMetadata(indexMetadata)
                .assignedShardIds(indexShardIds)
                .build();
    }

    private void handleIndexReplication(final IndexReplicateRequest replicateRequest) {
        String indexName = replicateRequest.getIndexMetadata().getIndexName();
        if (tasksManager.isTaskRunning(indexName)) {
            log.debug("IndexReplicationTask for '{}' is already running — skipping", indexName);
            return;
        }

        IndexReplicationTask task = replicationTaskFactory.create(replicateRequest);
        log.info("Scheduling IndexReplicationTask for '{}' with assigned shards: {}",
                indexName, replicateRequest.getAssignedShardIds());
        tasksManager.schedule(task);
    }
}