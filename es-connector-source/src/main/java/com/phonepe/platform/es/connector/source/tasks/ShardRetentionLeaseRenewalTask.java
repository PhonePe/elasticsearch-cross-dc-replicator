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
import com.google.inject.assistedinject.Assisted;
import com.phonepe.plaftorm.es.replicator.commons.job.JobContext;
import com.phonepe.plaftorm.es.replicator.commons.job.JobResponseCombiner;
import com.phonepe.plaftorm.es.replicator.commons.job.PollingJob;
import com.phonepe.plaftorm.es.replicator.commons.job.PollingJobType;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.source.Utils;
import com.phonepe.platform.es.connector.source.checkpoint.ShardsReplicationCheckpointManager;
import com.phonepe.platform.es.connector.source.config.ShardRetentionLeaseRenewalTaskConfig;
import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import com.phonepe.platform.es.connector.source.managers.ShardRetentionLeaseManager;
import com.phonepe.platform.es.connector.source.managers.TasksManager;
import com.phonepe.platform.es.connector.source.metrics.SourceMetricsHandler;
import com.phonepe.platform.es.connector.source.models.ShardReplicateRequest;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpoint;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.connector.source.exceptions.EpochFencedException;
import com.phonepe.platform.es.replicator.models.exceptions.ReplicatorError;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;

import java.util.Optional;

/**
 * Per-shard retention lease renewal task.
 * Periodically renews the retention lease based on the last flushed checkpoint from the centralized
 * checkpoint manager. Delegates actual lease renewal to {@link ShardRetentionLeaseManager}.
 *
 * <p>Fires events on renewal failures for monitoring and alerting.
 */
@Slf4j
public class ShardRetentionLeaseRenewalTask extends PollingJob<Void> {

    private final ShardReplicateRequest shardReplicateRequest;
    private final long epoch;
    private final TasksManager tasksManager;
    private final SourceEventsPublisher sourceEventsPublisher;
    private final ShardsReplicationCheckpointManager checkpointManager;
    private final ShardRetentionLeaseManager shardRetentionLeaseManager;

    @Inject
    @Builder
    public ShardRetentionLeaseRenewalTask(@Assisted final ShardReplicateRequest shardReplicateRequest,
                                          @Assisted final long epoch,
                                          final ESClient esClient,
                                          final MetricRegistry metricRegistry,
                                          final ReplicatorClusterInfo replicatorClusterInfo,
                                          final TasksManager tasksManager,
                                          final SourceEventsPublisher sourceEventsPublisher,
                                          final ShardsReplicationCheckpointManager checkpointManager,
                                          final SourceMetricsHandler sourceMetricsHandler,
                                          final ShardRetentionLeaseRenewalTaskConfig taskConfig) {
        super(PollingJobType.RETENTION_LEASE_RENEWAL, taskConfig.getPollConfig(), metricRegistry, replicatorClusterInfo);
        this.shardReplicateRequest = shardReplicateRequest;
        this.epoch = epoch;
        this.tasksManager = tasksManager;
        this.sourceEventsPublisher = sourceEventsPublisher;
        this.checkpointManager = checkpointManager;
        this.shardRetentionLeaseManager = new ShardRetentionLeaseManager(
                esClient,
                shardReplicateRequest,
                replicatorClusterInfo,
                sourceMetricsHandler);
    }

    @Override
    public String jobId() {
        return this.getClass().getSimpleName() + ":" + shardReplicateRequest.getShardId() + ":" + epoch;
    }

    @Override
    public void init() {
        log.info("Starting retention lease renewal for shard: {}", shardReplicateRequest.getShardId());

        sourceEventsPublisher.fireShardLeaseRenewalStartedEvent(shardReplicateRequest.getShardId(), shardReplicateRequest.getCurrentNodeId());
    }

    @Override
    public int poll(JobContext<Void> context, JobResponseCombiner<Void> responseCombiner) {
        try {
            checkEpochFencing();
            renewLeaseForShard();
        } catch (final EpochFencedException e) {
            log.warn("Epoch fenced for lease renewal task on shard: {}, taskEpoch: {}. Cancelling. {}",
                    shardReplicateRequest.getShardId(), this.epoch, e.getMessage());
            cancel();
            return 0;
        } catch (final Exception e) {
            if (Utils.handleIndexDeletedException(e.getCause(), jobId(), this::cancel)) {
                return 0;
            } else {
                throw ReplicatorError.propagate(e);
            }
        }
        return 0;
    }

    @Override
    public void cancel() {
        log.info("Stopping retention lease renewal for shard: {}", shardReplicateRequest.getShardId());
        sourceEventsPublisher.fireShardLeaseRenewalStoppedEvent(shardReplicateRequest.getShardId(),
                shardReplicateRequest.getCurrentNodeId());
        tasksManager.cancel(this.jobId());
    }

    @Override
    public void cleanup() {
        log.info("Cleaning up retention lease renewal task for shard: {}", shardReplicateRequest.getShardId());
        try {
            renewLeaseForShard();
        } catch (final Exception e) {
            log.error("Failed to cleanup lease for shard: {} - {}", shardReplicateRequest.getShardId(), e.getMessage(), e);
        }
    }

    private void renewLeaseForShard() {
        try {
            final Optional<ShardReplicationCheckpoint> lastFlushedCheckpoint =
                    checkpointManager.getLastFlushedCheckpoint(shardReplicateRequest.getEsShardId());

            if (lastFlushedCheckpoint.isEmpty()) {
                log.warn("No flushed checkpoint found for shard: {} - cannot renew lease",
                        shardReplicateRequest.getShardId());
            } else {
                final long sequenceNumber = lastFlushedCheckpoint.get().getSequence();
                shardRetentionLeaseManager.renewLease(sequenceNumber);
            }
        } catch (final Exception ex) {
            log.error("Failed to renew lease for shard: {} - {}", shardReplicateRequest.getShardId(), ex.getMessage(), ex);
            sourceEventsPublisher.fireShardLeaseRenewalFailedEvent(shardReplicateRequest.getShardId(),
                    shardReplicateRequest.getCurrentNodeId(), ex.getMessage());
            throw ex;
        }
    }

    private void checkEpochFencing() {
        long currentEpoch = checkpointManager.getCurrentEpoch(shardReplicateRequest.getEsShardId());
        if (currentEpoch > this.epoch) {
            throw new EpochFencedException(
                    String.format("Lease renewal task epoch %d is stale, current epoch is %d for shard: %s",
                            this.epoch, currentEpoch, shardReplicateRequest.getShardId()));
        }
    }
}
