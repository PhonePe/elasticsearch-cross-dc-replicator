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
import com.phonepe.plaftorm.es.replicator.commons.estimator.TranslogChangesFragmenter;
import com.phonepe.plaftorm.es.replicator.commons.exceptions.TranslogPayloadTooLargeException;
import com.phonepe.plaftorm.es.replicator.commons.job.Job;
import com.phonepe.plaftorm.es.replicator.commons.job.JobContext;
import com.phonepe.plaftorm.es.replicator.commons.job.JobResponseCombiner;
import com.phonepe.plaftorm.es.replicator.commons.job.PollingJob;
import com.phonepe.plaftorm.es.replicator.commons.job.PollingJobType;
import com.phonepe.plaftorm.es.replicator.commons.queue.MessageQueue;
import com.phonepe.plaftorm.es.replicator.commons.queue.WriteResult;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.source.Utils;
import com.phonepe.platform.es.connector.source.checkpoint.CheckpointFlushStrategy;
import com.phonepe.platform.es.connector.source.checkpoint.ShardsReplicationCheckpointManager;
import com.phonepe.platform.es.connector.source.config.ShardReplicationTaskConfig;
import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import com.phonepe.platform.es.connector.source.exceptions.CheckpointFlushStrategyMissingException;
import com.phonepe.platform.es.connector.source.exceptions.EpochFencedException;
import com.phonepe.platform.es.connector.source.exceptions.TranslogChangesWriteFailException;
import com.phonepe.platform.es.connector.source.factories.ShardRetentionLeaseMonitorTaskFactory;
import com.phonepe.platform.es.connector.source.factories.ShardRetentionLeaseRenewalTaskFactory;
import com.phonepe.platform.es.connector.source.managers.SourceReplicationManager;
import com.phonepe.platform.es.connector.source.managers.TasksManager;
import com.phonepe.platform.es.connector.source.metrics.SourceMetricsHandler;
import com.phonepe.platform.es.connector.source.models.ShardReplicateRequest;
import com.phonepe.platform.es.replicator.models.EsGetTranslogChangesResponse;
import com.phonepe.platform.es.replicator.models.EsShardRouting;
import com.phonepe.platform.es.replicator.models.GetTranslogChangesRequest;
import com.phonepe.platform.es.replicator.models.StoreLargeTranslogRequest;
import com.phonepe.platform.es.replicator.models.StoreLargeTranslogResponse;
import com.phonepe.platform.es.replicator.models.changes.LargeTranslogMetadata;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.exceptions.ReplicatorError;
import com.phonepe.platform.es.replicator.models.replication.ReplicationAction;

import java.util.ArrayList;
import java.util.List;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;
import lombok.val;
import org.apache.kafka.common.errors.RecordTooLargeException;

@Slf4j
public class ShardReplicationTask extends PollingJob<Void> {
    private static final Boolean PREFER_TRANSLOG = Boolean.parseBoolean(System.getProperty("preferTranslog", "false"));
    private final ShardReplicateRequest shardReplicateRequest;

    private final ShardsReplicationCheckpointManager shardsReplicationCheckpointManager;

    private final ESClient esClient;

    private final MessageQueue<TranslogChanges> messageQueue;

    private final ShardReplicationTaskConfig taskConfig;

    private final SourceReplicationManager sourceReplicationManager;

    private final TasksManager tasksManager;

    private final SourceMetricsHandler metricsHandler;

    private final SourceEventsPublisher sourceEventsPublisher;

    private final CheckpointFlushStrategy checkpointFlushStrategy;

    private final ShardRetentionLeaseRenewalTaskFactory shardRetentionLeaseRenewalTaskFactory;

    private final ShardRetentionLeaseMonitorTaskFactory shardRetentionLeaseMonitorTaskFactory;

    private List<Job<Void>> dependentJobs;

    private long epoch;

    @Inject
    @Builder
    public ShardReplicationTask(@Assisted final ShardReplicateRequest shardReplicateRequest,
                                final ShardsReplicationCheckpointManager shardsReplicationCheckpointManager,
                                final ESClient esClient,
                                final MessageQueue<TranslogChanges> messageQueue,
                                final ShardReplicationTaskConfig taskConfig,
                                final SourceReplicationManager sourceReplicationManager,
                                final TasksManager tasksManager,
                                final SourceMetricsHandler metricsHandler,
                                final MetricRegistry metricRegistry,
                                final ReplicatorClusterInfo replicatorClusterInfo,
                                final SourceEventsPublisher sourceEventsPublisher,
                                final CheckpointFlushStrategy checkpointFlushStrategy,
                                final ShardRetentionLeaseRenewalTaskFactory shardRetentionLeaseRenewalTaskFactory,
                                final ShardRetentionLeaseMonitorTaskFactory shardRetentionLeaseMonitorTaskFactory,
                                final ObjectMapper objectMapper) {
        super(PollingJobType.SHARD, taskConfig.getPollConfig(), metricRegistry, replicatorClusterInfo);
        this.taskConfig = taskConfig;
        this.shardReplicateRequest = shardReplicateRequest;
        this.shardsReplicationCheckpointManager = shardsReplicationCheckpointManager;
        this.esClient = esClient;
        this.messageQueue = messageQueue;
        this.sourceReplicationManager = sourceReplicationManager;
        this.tasksManager = tasksManager;
        this.metricsHandler = metricsHandler;
        this.checkpointFlushStrategy = checkpointFlushStrategy;
        this.sourceEventsPublisher = sourceEventsPublisher;
        this.shardRetentionLeaseRenewalTaskFactory = shardRetentionLeaseRenewalTaskFactory;
        this.shardRetentionLeaseMonitorTaskFactory = shardRetentionLeaseMonitorTaskFactory;
    }

    @Override
    public String jobId() {
        return shardReplicateRequest.getShardId();
    }

    @Override
    public void init() {
        shardsReplicationCheckpointManager.registerFlushStrategy(shardReplicateRequest.getEsShardId(), checkpointFlushStrategy);

        this.epoch = shardsReplicationCheckpointManager.incrementEpoch(shardReplicateRequest.getEsShardId());

        shardsReplicationCheckpointManager.loadCheckpoint(shardReplicateRequest.getEsShardId());

        log.info("Starting shard replication task for {} with epoch {} at start checkpoint: {}",
                shardReplicateRequest.getShardId(), epoch,
                shardsReplicationCheckpointManager.getLastCheckpoint(shardReplicateRequest.getEsShardId()));

        shardsReplicationCheckpointManager.updateFlushCheckpointIfNeeded(shardReplicateRequest.getShardRouting());
        initializeDependentJobs();

        sourceEventsPublisher.fireShardReplicationStartedEvent(
                ShardReplicateRequest.fromShardRouting(shardReplicateRequest.getShardRouting()),
                shardReplicateRequest.getCurrentNodeId());

        setupConnectorStateChangeListener();
    }

    private void initializeDependentJobs() {
        this.dependentJobs = List.of(shardRetentionLeaseRenewalTaskFactory.create(shardReplicateRequest, epoch),
                shardRetentionLeaseMonitorTaskFactory.create(shardReplicateRequest, epoch));
        tasksManager.schedule(dependentJobs);
    }

    private void setupConnectorStateChangeListener() {
        sourceReplicationManager.getOnConnectorStateChange()
                .connect(command -> {
                    if (command.getState().equals(ReplicationAction.STOP)) {
                        log.info("Connector was stopped... stopping {}", this.jobId());
                        cancel();
                    }
                });
    }

    @Override
    public int poll(final JobContext<Void> context, final JobResponseCombiner<Void> responseCombiner) {
        long endSequence = getStartSequence() + taskConfig.getPerPollRecordsFetchSize();
        try {

            long startTime = System.currentTimeMillis();
            EsShardRouting shardRouting = shardReplicateRequest.getShardRouting();

            GetTranslogChangesRequest request = GetTranslogChangesRequest.builder()
                    .shardId(shardRouting.getShardId())
                    .indexName(shardRouting.getIndexName())
                    .indexUUID(shardReplicateRequest.getIndexMetadata().getIndexUUID())
                    .fromSeqNo(getStartSequence())
                    .maxBatchSizeInBytes(taskConfig.getMaxBatchSizeInBytes())
                    .maxDocumentSizeInBatch(taskConfig.getTranslogBatchFragmentationConfig().getMaxFragmentSizeInBytes())
                    .toSeqNo(endSequence)
                    .preferTranslog(PREFER_TRANSLOG)
                    .build();

            EsGetTranslogChangesResponse response = esClient.getShardTranslogs(request);

            if (response == null || response.getChanges().isEmpty()) {
                log.debug("No new changes in shard: {} from seq: {} to {}", shardRouting.getEsShardId(),
                        request.getFromSeqNo(), request.getToSeqNo());

                shardsReplicationCheckpointManager.updateFlushCheckpointIfNeeded(shardRouting);
                return 0;
            }

            log.debug("Received {} changes for {}, fromSeq: {}, toSeq: {}", response.getChanges().size(), jobId(),
                    getStartSequence(), endSequence);

            WriteResult writeResult = taskConfig.getTranslogBatchFragmentationConfig().isEnabled()
                    ? fragmentAndPublish(shardRouting, response)
                    : publish(shardRouting, response);

            long endTime = System.currentTimeMillis();

            if (!writeResult.isSuccess()) {
                log.error("Failed in writing docs with IDs: {}", response.getDocumentIds());
                sourceEventsPublisher.fireShardChangesPolledEventFailure(jobId(), getStartSequence(), endSequence,
                        response.getChanges().size(), writeResult.getThrowable().getMessage());
                throw new TranslogChangesWriteFailException(
                        String.format("Error publishing changes to message queue for shard: %s", shardRouting.getEsShardId()),
                        writeResult.getThrowable());
            } else {
                metricsHandler.recordTranslogPushTime(shardRouting.getIndexName(), shardRouting.getShardId(), endTime - startTime);
                metricsHandler.recordSourceSeqNoMetrics(response, request);
                long checkpointToSave = response.getChanges().get(response.getChanges().size() - 1).getSeqNo();
                saveCheckpoint(checkpointToSave, shardRouting);
            }

            return response.getChanges().size();

        } catch (Exception e) {
            log.error("Error polling shard for routing {}", shardReplicateRequest, e);
            sourceEventsPublisher.fireShardChangesPolledEventFailure(jobId(), getStartSequence(), endSequence,
                    -1, e.getMessage());

            if (e instanceof EpochFencedException) {
                log.warn("Epoch fenced for shard: {}, epoch: {}. A newer worker owns this shard. Cancelling.",
                        shardReplicateRequest.getEsShardId(), this.epoch);
                cancel();
                return 0;
            } else if (Utils.handleIndexDeletedException(e, this.jobId(), this::cancel)) {
                return 0;
            } else if (e instanceof CheckpointFlushStrategyMissingException) {
                log.error("No flush strategy registered for shard: {}, checkpoint will not be flushed", shardReplicateRequest.getEsShardId());
                sourceEventsPublisher.fireFlushStrategyMissingEvent(shardReplicateRequest.getEsShardId().getIndexName(),
                        shardReplicateRequest.getEsShardId().getId());
            }
            throw ReplicatorError.propagate(e);
        }
    }

    @Override
    public boolean requiresShutdownCleanup() {
        return true;
    }

    @Override
    public void cancel() {
        log.info("Stopping shard replication task for shard: {}", shardReplicateRequest.getEsShardId());
        tasksManager.cancel(this.jobId());
    }

    @Override
    public void cleanup() {
        log.info("Cleaning up shard replication task for shard: {} with epoch: {}", shardReplicateRequest.getEsShardId(), epoch);
        try {
            shardsReplicationCheckpointManager.forceFlushCheckpoint(shardReplicateRequest.getEsShardId());
            log.info("Force flushed checkpoint for shard: {} during cleanup", shardReplicateRequest.getEsShardId());
        } catch (final Exception e) {
            log.error("Failed to flush checkpoint for shard during cleanup: {} - {}",
                    shardReplicateRequest.getEsShardId(), e.getMessage());
        } finally {
            dependentJobs.forEach(this::cancelAndCleanup);
            shardsReplicationCheckpointManager.cleanupShard(shardReplicateRequest.getEsShardId(), epoch);
        }
        log.info("Completed cleanup for shard replication task for shard: {}", shardReplicateRequest.getEsShardId());
    }

    private WriteResult publish(EsShardRouting shardRouting, EsGetTranslogChangesResponse response) {
        try {
            final TranslogChanges translogChanges = TranslogChanges.builder()
                    .shardId(shardRouting.getShardId())
                    .indexName(shardRouting.getIndexName())
                    .connectorSentTimestamp(System.currentTimeMillis())
                    .maxSeqNoOfUpdatesOrDeletes(response.getMaxSeqNoOfUpdatesOrDeletes())
                    .translogs(response.getChanges())
                    .build();
            WriteResult writeResult = messageQueue.write(
                    translogChanges, shardReplicateRequest.getShardId());

            if (!writeResult.isSuccess() && writeResult.getThrowable() instanceof RecordTooLargeException) {
                return handleLargeTranslogRequest(shardRouting, response, writeResult.getThrowable());
            }else {
                return writeResult;
            }
        } catch (final Exception ex) {
            log.error("Exception writing translog to queue for shard: {}", shardRouting.getEsShardId(), ex);
            return buildMessageWriteResultFailure(ex);
        }
    }

    private WriteResult fragmentAndPublish(EsShardRouting shardRouting, EsGetTranslogChangesResponse response) {
        List<TranslogChanges> fragementedTranslogs;
        try {
            TranslogChangesFragmenter translogChangesAssembler = new TranslogChangesFragmenter(
                    shardRouting.getIndexName(), shardRouting.getShardId(), System.currentTimeMillis(),
                    response.getMaxSeqNoOfUpdatesOrDeletes(), taskConfig.getTranslogBatchFragmentationConfig()
                    .getMaxFragmentSizeInBytes());

            fragementedTranslogs = translogChangesAssembler.fragment(response.getChanges());
            WriteResult writeResult = messageQueue.writeBatch(fragementedTranslogs, shardReplicateRequest.getShardId());

            if (writeResult.isSuccess()) {
                fragementedTranslogs.forEach(
                        translogChanges -> metricsHandler.recordSourceTranslogMetrics(translogChanges, response));
            }
            return writeResult;
        } catch (final TranslogPayloadTooLargeException ex) {
            return handleLargeTranslogRequest(shardRouting, response, ex);
        } catch (final Exception ex) {
            log.error("Exception occurred while fragmenting or publishing translog changes for shard: {}", shardRouting.getEsShardId(), ex);
            return buildMessageWriteResultFailure(ex);
        }
    }

    private WriteResult handleLargeTranslogRequest(final EsShardRouting shardRouting,
                                                   final EsGetTranslogChangesResponse response,
                                                   final Throwable ex) {
        if(!taskConfig.isPullBasedReplicationEnabled()) {
            return buildMessageWriteResultFailure(ex);
        } else {
            long toSeqNo = response.getChanges().get(response.getChanges().size() - 1).getSeqNo();

            log.warn("{} encountered while publishing changes for shard: {}, fromSeqNo: {} to toSeqNo: {}" +
                            "Storing large translog in separate index and continuing replication.",
                    ex.getClass().getSimpleName(), shardRouting.getEsShardId(), response.getFromSeqNo(), toSeqNo);

            sourceEventsPublisher.fireLargeTranslogDetectedEvent(shardRouting.getShardId(), response.getFromSeqNo(),
                    toSeqNo, shardRouting.getIndexName(), ex.getMessage());

            return storeAndPublishLargeTranslogEvent(shardRouting, response, toSeqNo);
        }
    }

    private WriteResult storeAndPublishLargeTranslogEvent(final EsShardRouting shardRouting,
                                                          final EsGetTranslogChangesResponse response,
                                                          long toSeqNo) {
        try {
            final StoreLargeTranslogRequest storeRequest = StoreLargeTranslogRequest.builder()
                    .largeTranslogIndexName(taskConfig.getLargeTranslogIndexName())
                    .indexName(shardRouting.getIndexName())
                    .indexUUID(shardReplicateRequest.getIndexMetadata().getIndexUUID())
                    .maxBatchSizeInBytes(Long.MAX_VALUE)
                    .maxDocumentSizeInBatch(Long.MAX_VALUE)
                    .shardId(shardRouting.getShardId())
                    .fromSeqNo(response.getFromSeqNo())
                    .toSeqNo(toSeqNo)
                    .preferTranslog(PREFER_TRANSLOG)
                    .build();

            final StoreLargeTranslogResponse storeResponse = esClient.storeLargeTranslog(storeRequest);

            if (!storeResponse.isSuccess()) {
                log.error("Failed to store large translog for shard: {}, error: {}",
                        shardRouting.getEsShardId(), storeResponse.getErrorMessage());
                sourceEventsPublisher.fireStoreLargeTranslogFailedEvent(shardRouting.getShardId(), response.getFromSeqNo(),
                        toSeqNo, shardRouting.getIndexName(), storeResponse.getErrorMessage());

                return buildMessageWriteResultFailure(
                        new Exception("Failed to store large translog: " + storeResponse.getErrorMessage()));
            }

            log.info("Successfully stored large translog with document ID: {} for shard: {}, seqNos: {}-{}",
                    storeResponse.getDocumentId(), shardRouting.getEsShardId(),
                    response.getFromSeqNo(), toSeqNo);

            long translogSizeInBytes = response.getChanges().stream()
                    .mapToLong(t -> t.getTranslogBytes().length())
                    .sum();

            final TranslogChanges largeTranslogMessage = TranslogChanges.builder()
                    .shardId(shardRouting.getShardId())
                    .indexName(shardRouting.getIndexName())
                    .largeTranslogMetadata(LargeTranslogMetadata.builder()
                            .largeTranslogDocumentId(storeResponse.getDocumentId())
                            .translogSizeInBytes(translogSizeInBytes)
                            .build())
                    .connectorSentTimestamp(System.currentTimeMillis())
                    .translogs(new ArrayList<>())
                    .build();

            return messageQueue.write(largeTranslogMessage, shardReplicateRequest.getShardId());
        } catch (final Exception exception) {
            log.error("Error publishing large translog event for shard: {}", shardRouting.getEsShardId(), exception);
            return buildMessageWriteResultFailure(exception);
        }
    }

    private WriteResult buildMessageWriteResultFailure(final Throwable exception) {
        return WriteResult.builder()
                .success(false)
                .throwable(exception)
                .build();
    }

    private void saveCheckpoint(long checkpointToSave, EsShardRouting shardRouting) {
        // save last sequence number in the response
        val saved = shardsReplicationCheckpointManager.saveCheckpoint(
                shardRouting.getEsShardId(), checkpointToSave, this.epoch);
        if (saved) {
            log.info("Saved checkpoint for shard: {}, as {}", shardRouting.getEsShardId(), checkpointToSave);
            sourceEventsPublisher.fireSaveCheckpointEvent(ShardReplicateRequest.fromShardRouting(shardRouting), checkpointToSave);
        }
    }

    private long getStartSequence() {
        return shardsReplicationCheckpointManager.getLastCheckpoint(shardReplicateRequest.getEsShardId())
                .map(c -> c.getSequence() + 1)
                .orElse(0L);
    }

    private void cancelAndCleanup(Job<Void> job) {
        job.cancel();
        job.cleanup();
    }
}
