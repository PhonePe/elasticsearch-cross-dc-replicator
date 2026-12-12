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
import com.phonepe.platform.es.connector.source.config.ShardRetentionLeaseMonitorTaskConfig;
import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import com.phonepe.platform.es.connector.source.exceptions.EpochFencedException;
import com.phonepe.platform.es.connector.source.managers.TasksManager;
import com.phonepe.platform.es.connector.source.models.ShardReplicateRequest;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.exceptions.ReplicatorError;
import com.phonepe.platform.es.replicator.models.leases.ESRetentionLease;
import lombok.Builder;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.Optional;

/**
 * Per-shard retention lease monitor. Fires an event if the retention lease is missing
 * or stale for a configured duration.
 */
@Slf4j
public class ShardRetentionLeaseMonitorTask extends PollingJob<Void> {

    private final ESClient esClient;
    private final ShardReplicateRequest shardReplicateRequest;
    private final long epoch;
    private final TasksManager tasksManager;
    private final SourceEventsPublisher sourceEventsPublisher;
    private final ShardsReplicationCheckpointManager checkpointManager;
    private long previousRetainingSeqNo = -1;
    private long firstMissingLeaseTimestamp = 0;
    private int consecutiveViolationCount = 0;
    private final Duration alertThreshold;

    @Inject
    @Builder
    public ShardRetentionLeaseMonitorTask(@Assisted final ShardReplicateRequest shardReplicateRequest,
                                          @Assisted final long epoch,
                                          final ESClient esClient,
                                          final MetricRegistry metricRegistry,
                                          final ReplicatorClusterInfo replicatorClusterInfo,
                                          final TasksManager tasksManager,
                                          final SourceEventsPublisher sourceEventsPublisher,
                                          final ShardsReplicationCheckpointManager checkpointManager,
                                          final ShardRetentionLeaseMonitorTaskConfig taskConfig) {
        super(PollingJobType.RETENTION_LEASE_MONITOR, taskConfig.getPollConfig(), metricRegistry, replicatorClusterInfo);
        this.esClient = esClient;
        this.shardReplicateRequest = shardReplicateRequest;
        this.epoch = epoch;
        this.tasksManager = tasksManager;
        this.sourceEventsPublisher = sourceEventsPublisher;
        this.checkpointManager = checkpointManager;
        this.alertThreshold = Duration.ofMinutes(taskConfig.getAlertThresholdInMinutes());
    }

    @Override
    public String jobId() {
        return ShardRetentionLeaseMonitorTask.class.getSimpleName() + ":" + shardReplicateRequest.getShardId() + ":" + epoch;
    }

    @Override
    public void init() {
        log.info("Starting retention lease monitor for shard: {}", shardReplicateRequest.getShardId());

        sourceEventsPublisher.fireShardLeaseMonitoringStartedEvent(shardReplicateRequest.getShardId(), shardReplicateRequest.getCurrentNodeId());
    }

    @Override
    public int poll(JobContext<Void> context, JobResponseCombiner<Void> responseCombiner) {
        try {
            checkEpochFencing();

            final String indexName = shardReplicateRequest.getShardRouting().getIndexName();
            final int shardId = shardReplicateRequest.getShardRouting().getShardId();

            final Optional<ESRetentionLease> retentionLease = esClient.getShardRetentionLease(indexName, shardId);

            if (retentionLease.isPresent()) {
                final ESRetentionLease esRetentionLease = retentionLease.get();
                log.debug("Retention lease found for indexName: {}, shardId: {}, esrLease: {}", indexName, shardId, esRetentionLease);
                checkLeaseViolation(indexName, shardId, esRetentionLease.getLeaseId(), esRetentionLease.getLocalCheckpoint(),
                        esRetentionLease.getRetainingSeqNo(), esRetentionLease.getTimestamp());
            } else {
                checkMissingLease(indexName, shardId);
            }
            return 0;
        } catch (final EpochFencedException e) {
            log.warn("Epoch fenced for lease monitor task on shard: {}, taskEpoch: {}. Cancelling. {}",
                    shardReplicateRequest.getShardId(), this.epoch, e.getMessage());
            cancel();
            return 0;
        } catch (final Exception e) {
            log.error("Failed to monitor lease for shard: {} - {}", shardReplicateRequest.getShardId(), e.getMessage(), e);

            sourceEventsPublisher.fireShardLeaseMonitoringFailedEvent(shardReplicateRequest.getShardId(),
                    shardReplicateRequest.getCurrentNodeId(), e.getMessage());
            if (Utils.handleIndexDeletedException(e, this.jobId(), this::cancel)) {
                return 0;
            } else {
                throw ReplicatorError.propagate(e);
            }
        }
    }

    private void checkMissingLease(@NonNull final String indexName, final int shardId) {
        final long now = System.currentTimeMillis();

        if (firstMissingLeaseTimestamp == 0) {
            firstMissingLeaseTimestamp = now;
            log.info("Lease missing for shard={}:{} - starting to track", indexName, shardId);
        } else {
            final long missingDuration = now - firstMissingLeaseTimestamp;
            if (missingDuration >= alertThreshold.toMillis()) {
                log.error("RETENTION LEASE MISSING: shard={}:{} missingDuration={}ms (threshold={}ms) ", indexName, shardId, missingDuration, alertThreshold.toMillis());
                sourceEventsPublisher.fireMissingShardLeaseDetectedEvent(shardReplicateRequest.getShardId(), shardReplicateRequest.getCurrentNodeId(),
                        missingDuration);
            }
        }
    }

    private void checkLeaseViolation(@NonNull final String indexName, final int shardId, @NonNull final String leaseId,
                                    final long currentLocalCheckpoint, final long currentRetainingSeqNo,
                                    final long leaseTimestamp) {
        final long now = System.currentTimeMillis();
        final long leaseAge = now - leaseTimestamp;


        final boolean violates = (previousRetainingSeqNo != -1 &&
                currentLocalCheckpoint > currentRetainingSeqNo && previousRetainingSeqNo == currentRetainingSeqNo &&
                leaseAge >= alertThreshold.toMillis());

        if (violates) {
            consecutiveViolationCount++;
            if (consecutiveViolationCount >= 2) {
                log.error("RETENTION LEASE STALE: shard={}:{} leaseId={} leaseAge={}ms (threshold={}ms) " +
                        "localCheckpoint={} retainingSeqNo={} consecutiveViolations={}", indexName, shardId, leaseId,
                        leaseAge, alertThreshold.toMillis(), currentLocalCheckpoint, currentRetainingSeqNo,
                        consecutiveViolationCount);

                sourceEventsPublisher.fireStaleShardLeaseDetectedEvent(shardReplicateRequest.getShardId(),
                        shardReplicateRequest.getCurrentNodeId(), leaseAge, currentLocalCheckpoint, currentRetainingSeqNo);
            } else {
                log.warn("Potential stale lease for shard={}:{}, leaseAge={}ms, localCheckpoint={}, retainingSeqNo={}. " +
                        "Waiting for next poll to confirm.", indexName, shardId, leaseAge, currentLocalCheckpoint,
                        currentRetainingSeqNo);
            }
        } else {
            consecutiveViolationCount = 0;
        }
        previousRetainingSeqNo = currentRetainingSeqNo;
    }

    @Override
    public void cancel() {
        log.info("Stopping retention lease monitor for shard: {}", shardReplicateRequest.getShardId());
        sourceEventsPublisher.fireShardLeaseMonitoringStoppedEvent(shardReplicateRequest.getShardId(), shardReplicateRequest.getCurrentNodeId());
        tasksManager.cancel(this.jobId());
    }

    private void checkEpochFencing() {
        long currentEpoch = checkpointManager.getCurrentEpoch(shardReplicateRequest.getEsShardId());
        if (currentEpoch > this.epoch) {
            throw new EpochFencedException(
                    String.format("Lease monitor task epoch %d is stale, current epoch is %d for shard: %s",
                            this.epoch, currentEpoch, shardReplicateRequest.getShardId()));
        }
    }
}
