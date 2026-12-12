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

package com.phonepe.platform.es.connector.source.events;


import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.events.models.AutoFollowEvent;
import com.phonepe.platform.es.replicator.models.events.models.EventType;
import com.phonepe.platform.es.replicator.models.events.models.HelixResourceEvent;
import com.phonepe.platform.es.replicator.models.events.models.LargeTranslogCleanupEvent;
import com.phonepe.platform.es.replicator.models.events.models.LargeTranslogsEvent;
import com.phonepe.platform.es.replicator.models.events.models.MetadataChangedEvent;
import com.phonepe.platform.es.replicator.models.events.models.MissingShardLeaseDetectedEvent;
import com.phonepe.platform.es.replicator.models.events.models.ReplicatorEvent;
import com.phonepe.platform.es.replicator.models.events.models.SaveCheckpointEvent;
import com.phonepe.platform.es.replicator.models.events.models.ShardChangesPolledEvent;
import com.phonepe.platform.es.replicator.models.events.models.ShardFlushStrategyMissingEvent;
import com.phonepe.platform.es.replicator.models.events.models.ShardLeaseMonitorTaskEvent;
import com.phonepe.platform.es.replicator.models.events.models.ShardReplicationTaskEvent;
import com.phonepe.platform.es.replicator.models.events.models.ShardRetentionLeaseRenewalTaskEvent;
import com.phonepe.platform.es.replicator.models.events.models.ShutdownEvent;
import com.phonepe.platform.es.replicator.models.events.models.StaleShardLeaseDetectedEvent;
import com.phonepe.platform.es.replicator.models.events.models.TaskEvent;
import com.phonepe.platform.es.replicator.models.metadata.impl.IndexMetadata;
import io.appform.signals.signalhandlers.SignalConsumer;
import io.appform.signals.signals.ConsumingFireForgetSignal;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Singleton
public class SourceEventsPublisher {

    private final ConsumingFireForgetSignal<ReplicatorEvent<?>> signal;
    private final ReplicatorClusterInfo replicatorClusterInfo;

    @Inject
    public SourceEventsPublisher(@NonNull ReplicatorClusterInfo replicatorClusterInfo) {
        signal = new ConsumingFireForgetSignal<>();
        this.replicatorClusterInfo = replicatorClusterInfo;
    }

    public void registerEventsListener(SignalConsumer<ReplicatorEvent<?>> consumer) {
        this.signal.connect(consumer);
    }

    public void fireTaskCancellationEvent(String jobId) {
        EventType eventType = EventType.TASK_CANCELLED;
        TaskEvent taskEvent = TaskEvent.builder()
                .eventType(eventType)
                .jobId(jobId)
                .build();
        dispatch(taskEvent, eventType);
    }

    public void fireAutoFollowErrorEvent(Exception ex,
                                         String jobId) {
        if (jobId != null) {
            AutoFollowEvent event = AutoFollowEvent.builder()
                    .jobId(jobId)
                    .errorMessage(ex.getMessage())
                    .build();
            dispatch(event, EventType.AUTO_FOLLOW_FAILURE);
        }
    }

    public void fireShardReplicationStartedEvent(String shardID,
                                                 String nodeID) {
        EventType eventType = EventType.SHARD_REPLICATION_STARTED;
        ShardReplicationTaskEvent taskEvent = buildShardReplicationTaskStatusEvent(eventType, shardID, nodeID);
        dispatch(taskEvent, eventType);
    }

    public void fireStopNonRunningShardOnCurrentNode(String shardID,
                                                     String nodeID) {
        EventType eventType = EventType.SHARD_REPLICATION_STOPPED_ON_STOP;
        ShardReplicationTaskEvent taskEvent = buildShardReplicationTaskStatusEvent(eventType, shardID, nodeID);
        dispatch(taskEvent, eventType);
    }

    public void fireStopShardMovedToAnotherNode(String shardID,
                                                String nodeID) {
        EventType eventType = EventType.SHARD_REPLICATION_STOPPED_ON_MOVED;
        ShardReplicationTaskEvent taskEvent = buildShardReplicationTaskStatusEvent(eventType, shardID, nodeID);
        dispatch(taskEvent, eventType);
    }


    public void fireShardLeaseMonitoringStoppedEvent(final String shardID,
                                                     final String nodeID) {
        final EventType eventType = EventType.SHARD_LEASE_MONITORING_STOPPED;
        final ShardLeaseMonitorTaskEvent taskEvent = buildShardLeaseMonitorTaskStatusEvent(eventType, shardID, nodeID);
        dispatch(taskEvent, eventType);
    }

    public void fireShardLeaseMonitoringStartedEvent(final String shardID, final String nodeID) {
        final EventType eventType = EventType.SHARD_LEASE_MONITORING_STARTED;
        final ShardLeaseMonitorTaskEvent taskEvent = buildShardLeaseMonitorTaskStatusEvent(eventType, shardID, nodeID);
        dispatch(taskEvent, eventType);
    }

    public void fireStaleShardLeaseDetectedEvent(final String shardID, final String nodeID,
                                                 final long leaseAge, final long currentLocalCheckpoint,
                                                 final long currentRetainingSeqNo) {
        final EventType eventType = EventType.STALE_SHARD_LEASE_DETECTED;
        final StaleShardLeaseDetectedEvent taskEvent = buildStaleShardLeaseDetectedEvent(eventType, shardID, nodeID, leaseAge,
                currentLocalCheckpoint, currentRetainingSeqNo);
        dispatch(taskEvent, eventType);
    }

    public void fireMissingShardLeaseDetectedEvent(final String shardID, final String nodeID,
                                                   final long missingLeaseAge) {
        final EventType eventType = EventType.MISSING_SHARD_LEASE_DETECTED;
        final MissingShardLeaseDetectedEvent taskEvent = buildMissingShardLeaseDetectedEvent(eventType, shardID, nodeID, missingLeaseAge);
        dispatch(taskEvent, eventType);
    }


    public void fireShardLeaseRenewalStoppedEvent(final String shardID,
                                                     final String nodeID) {
        final EventType eventType = EventType.SHARD_LEASE_RENEWAL_STOPPED;
        final ShardRetentionLeaseRenewalTaskEvent taskEvent = buildShardLeaseRenewalTaskStatusEvent(eventType, shardID, nodeID);
        dispatch(taskEvent, eventType);
    }

    public void fireShardLeaseRenewalStartedEvent(final String shardID, final String nodeID) {
        final EventType eventType = EventType.SHARD_LEASE_RENEWAL_STARTED;
        final ShardRetentionLeaseRenewalTaskEvent taskEvent = buildShardLeaseRenewalTaskStatusEvent(eventType, shardID, nodeID);
        dispatch(taskEvent, eventType);
    }

    public void fireShardLeaseRenewalFailedEvent(final String shardID, final String nodeID,
                                                 final String errorMessage) {
        final EventType eventType = EventType.SHARD_LEASE_RENEWAL_FAILED;
        final ShardRetentionLeaseRenewalTaskEvent taskEvent = buildShardLeaseRenewalTaskFailedEvent(eventType, shardID, nodeID, errorMessage);
        dispatch(taskEvent, eventType);
    }

    public void fireShardLeaseMonitoringFailedEvent(final String shardID, final String nodeID,
                                                 final String errorMessage) {
        final EventType eventType = EventType.SHARD_LEASE_MONITORING_FAILED;
        final ShardLeaseMonitorTaskEvent taskEvent = buildShardLeaseMonitorTaskFailedEvent(eventType, shardID, nodeID, errorMessage);
        dispatch(taskEvent, eventType);
    }

    public void fireFlushStrategyMissingEvent(final String indexName, final int shardId) {
        final EventType eventType = EventType.FLUSH_STRATEGY_REGISTRY_MISSING;
        final ShardFlushStrategyMissingEvent taskEvent = buildShardFlushStrategyMissingEvent(eventType, indexName, shardId);
        dispatch(taskEvent, eventType);
    }

    public void fireMetadataChangedEvent(IndexMetadata indexMetadata) {
        MetadataChangedEvent event = MetadataChangedEvent.builder()
                .index(indexMetadata.getEsIndexMetadata()
                        .getIndexName())
                .metadata(indexMetadata.getEsIndexMetadata()
                        .toString())
                .build();
        dispatch(event, EventType.METADATA_CHANGED);
    }

    public void fireShardChangesPolledEventFailure(String shardID,
                                                   long startSequence,
                                                   long endSequence,
                                                   int size,
                                                   String message) {
        ShardChangesPolledEvent event = ShardChangesPolledEvent.builder()
                .shardID(shardID)
                .startSequence(startSequence)
                .endSequence(endSequence)
                .size(size)
                .errorMessage(message)
                .build();
        dispatch(event, EventType.SHARD_CHANGES_POLLED_FAILURE);
    }

    public void fireSaveCheckpointEvent(String shardID,
                                        long checkpointToSave) {
        SaveCheckpointEvent event = SaveCheckpointEvent.builder()
                .shardID(shardID)
                .checkpointToSave(checkpointToSave)
                .build();
        dispatch(event, EventType.CHECKPOINT_SAVED);
    }

    public void fireShutdownInitiatedEvent(final int activeTaskCount) {
        final ShutdownEvent event = ShutdownEvent.builder()
                .eventType(EventType.SHUTDOWN_INITIATED)
                .activeTaskCount(activeTaskCount)
                .message("Graceful shutdown initiated")
                .build();
        dispatch(event, EventType.SHUTDOWN_INITIATED);
    }

    public void fireShutdownCompletedEvent(final int remainingTaskCount, final boolean timedOut) {
        final ShutdownEvent event = ShutdownEvent.builder()
                .eventType(EventType.SHUTDOWN_COMPLETED)
                .activeTaskCount(remainingTaskCount)
                .message(timedOut ? "Graceful shutdown completed with timeout" : "Graceful shutdown completed successfully")
                .build();
        dispatch(event, EventType.SHUTDOWN_COMPLETED);
    }


    public void fireLargeTranslogDetectedEvent(int shardID, long fromSeqNo, long toSeqNo,
                                               String indexName, String errorMessage) {
        LargeTranslogsEvent event = LargeTranslogsEvent.builder()
                .indexName(indexName)
                .shardId(shardID)
                .fromSeqNo(fromSeqNo)
                .toSeqNo(toSeqNo)
                .errorMessage(errorMessage)
                .build();
        dispatch(event, EventType.LARGE_TRANSLOG_DETECTED);
    }


    public void fireStoreLargeTranslogFailedEvent(int shardID, long fromSeqNo, long toSeqNo,
                                               String indexName, String errorMessage) {
        LargeTranslogsEvent event = LargeTranslogsEvent.builder()
                .indexName(indexName)
                .shardId(shardID)
                .fromSeqNo(fromSeqNo)
                .toSeqNo(toSeqNo)
                .errorMessage(errorMessage)
                .build();
        dispatch(event, EventType.LARGE_TRANSLOG_STORE_FAILED);
    }

    public void fireHelixResourceRegisteredEvent(final String workerId, final String indexName, final int numShards, final String message) {
        final EventType eventType = EventType.HELIX_RESOURCE_REGISTERED;
        final HelixResourceEvent event = HelixResourceEvent.builder()
                .eventType(eventType)
                .workerId(workerId)
                .indexName(indexName)
                .numShards(numShards)
                .message(message)
                .build();
        dispatch(event, eventType);
    }

    public void fireHelixResourceDroppedEvent(final String workerId, final String indexName, final String message) {
        final EventType eventType = EventType.HELIX_RESOURCE_DROPPED;
        final HelixResourceEvent event = HelixResourceEvent.builder()
                .eventType(eventType)
                .workerId(workerId)
                .indexName(indexName)
                .message(message)
                .build();
        dispatch(event, eventType);
    }

    public void fireHelixUpdateResourcesAbortedEvent(final String workerId, final String message) {
        final EventType eventType = EventType.HELIX_UPDATE_RESOURCES_ABORTED;
        final HelixResourceEvent event = HelixResourceEvent.builder()
                .eventType(eventType)
                .workerId(workerId)
                .message(message)
                .build();
        dispatch(event, eventType);
    }

    public void fireHelixExternalViewReadFailedEvent(final String workerId, final String message) {
        final EventType eventType = EventType.HELIX_EXTERNAL_VIEW_READ_FAILED;
        final HelixResourceEvent event = HelixResourceEvent.builder()
                .eventType(eventType)
                .workerId(workerId)
                .message(message)
                .build();
        dispatch(event, eventType);
    }

    public void fireHelixOfflineInstancesPurgedEvent(final String workerId, final String message) {
        final EventType eventType = EventType.HELIX_OFFLINE_INSTANCES_PURGED;
        final HelixResourceEvent event = HelixResourceEvent.builder()
                .eventType(eventType)
                .workerId(workerId)
                .message(message)
                .build();
        dispatch(event, eventType);
    }

    public void fireHelixOfflineInstancesPurgeFailedEvent(final String workerId, final String message) {
        final EventType eventType = EventType.HELIX_OFFLINE_INSTANCES_PURGE_FAILED;
        final HelixResourceEvent event = HelixResourceEvent.builder()
                .eventType(eventType)
                .workerId(workerId)
                .message(message)
                .build();
        dispatch(event, eventType);
    }

    public void fireHelixIdealExternalViewDiscrepancyEvent(final String workerId, final String message) {
        final EventType eventType = EventType.HELIX_IDEAL_EXTERNAL_VIEW_DISCREPANCY;
        final HelixResourceEvent event = HelixResourceEvent.builder()
                .eventType(eventType)
                .workerId(workerId)
                .message(message)
                .build();
        dispatch(event, eventType);
    }

    public void fireHelixQuorumNotMetEvent(final String message) {
        final EventType eventType = EventType.HELIX_QUORUM_NOT_MET;
        final HelixResourceEvent event = HelixResourceEvent.builder()
                .eventType(eventType)
                .message(message)
                .build();
        dispatch(event, eventType);
    }

    public void fireHelixDiscrepancyCheckFailedEvent(final String workerId, final String message) {
        final EventType eventType = EventType.HELIX_DISCREPANCY_CHECK_FAILED;
        final HelixResourceEvent event = HelixResourceEvent.builder()
                .eventType(eventType)
                .workerId(workerId)
                .message(message)
                .build();
        dispatch(event, eventType);
    }

    public void fireLargeTranslogCleanupCompletedEvent(final String indexName,
                                                       final long deletedCount,
                                                       final long retentionMs) {
        final LargeTranslogCleanupEvent event = LargeTranslogCleanupEvent.builder()
                .indexName(indexName)
                .deletedCount(deletedCount)
                .retentionMs(retentionMs)
                .build();
        dispatch(event, EventType.LARGE_TRANSLOG_CLEANUP_COMPLETED);
    }

    public void fireLargeTranslogCleanupFailedEvent(final String indexName,
                                                    final long retentionMs,
                                                    final String errorMessage) {
        final LargeTranslogCleanupEvent event = LargeTranslogCleanupEvent.builder()
                .indexName(indexName)
                .retentionMs(retentionMs)
                .errorMessage(errorMessage)
                .build();
        dispatch(event, EventType.LARGE_TRANSLOG_CLEANUP_FAILED);
    }

    private void dispatch(Object event,
                          EventType eventType) {
        signal.dispatch(ReplicatorEvent.builder()
                .eventType(eventType)
                .data(event)
                .clusterInfo(replicatorClusterInfo)
                .generatedAtTimestamp(System.currentTimeMillis())
                .build());
    }

    private ShardReplicationTaskEvent buildShardReplicationTaskStatusEvent(EventType eventType,
                                                                           String shardID,
                                                                           String nodeID) {
        return ShardReplicationTaskEvent.builder()
                .eventType(eventType)
                .shardID(shardID)
                .nodeID(nodeID)
                .build();
    }

    private ShardLeaseMonitorTaskEvent buildShardLeaseMonitorTaskStatusEvent(final EventType eventType, final String shardID,
                                                                             final String nodeID) {
        return ShardLeaseMonitorTaskEvent.builder()
                .eventType(eventType)
                .shardID(shardID)
                .nodeID(nodeID)
                .build();
    }

    private StaleShardLeaseDetectedEvent buildStaleShardLeaseDetectedEvent(final EventType eventType, final String shardID,
                                                                           final String nodeID, final long leaseAge,
                                                                           final long currentLocalCheckpoint, final long currentRetainingSeqNo) {
        return StaleShardLeaseDetectedEvent.builder()
                .eventType(eventType)
                .shardID(shardID)
                .nodeID(nodeID)
                .leaseAge(leaseAge)
                .currentLocalCheckpoint(currentLocalCheckpoint)
                .currentRetainingSeqNo(currentRetainingSeqNo)
                .build();
    }

    private MissingShardLeaseDetectedEvent buildMissingShardLeaseDetectedEvent(final EventType eventType, final String shardID,
                                                                               final String nodeID, final long missingLeaseAge) {
        return MissingShardLeaseDetectedEvent.builder()
                .eventType(eventType)
                .shardID(shardID)
                .nodeID(nodeID)
                .missingLeaseAge(missingLeaseAge)
                .build();
    }

    private ShardRetentionLeaseRenewalTaskEvent buildShardLeaseRenewalTaskStatusEvent(final EventType eventType, final String shardID,
                                                                                      final String nodeID) {
        return ShardRetentionLeaseRenewalTaskEvent.builder()
                .eventType(eventType)
                .shardID(shardID)
                .nodeID(nodeID)
                .build();
    }

    private ShardRetentionLeaseRenewalTaskEvent buildShardLeaseRenewalTaskFailedEvent(final EventType eventType, final String shardID,
                                                                             final String nodeID, final String errorMessage) {
        return ShardRetentionLeaseRenewalTaskEvent.builder()
                .eventType(eventType)
                .shardID(shardID)
                .nodeID(nodeID)
                .errorMessage(errorMessage)
                .build();
    }

    private ShardLeaseMonitorTaskEvent buildShardLeaseMonitorTaskFailedEvent(final EventType eventType, final String shardID,
                                                                                      final String nodeID, final String errorMessage) {
        return ShardLeaseMonitorTaskEvent.builder()
                .eventType(eventType)
                .shardID(shardID)
                .nodeID(nodeID)
                .errorMessage(errorMessage)
                .build();
    }

    private ShardFlushStrategyMissingEvent buildShardFlushStrategyMissingEvent(final EventType eventType, final String indexName, final int shardId) {
        return ShardFlushStrategyMissingEvent.builder()
                .eventType(eventType)
                .indexName(indexName)
                .shardId(shardId)
                .build();
    }
}
