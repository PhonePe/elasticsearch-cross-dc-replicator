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

package com.phonepe.platform.es.connector.source.managers.impl;

import static com.phonepe.plaftorm.es.replicator.commons.utils.CommonUtility.INDEX_REPLICATION_ROLE;

import com.google.inject.Inject;
import com.google.inject.Injector;
import com.phonepe.plaftorm.es.replicator.commons.cluster.ReplicationClusterController;
import com.phonepe.plaftorm.es.replicator.commons.queue.WriteResult;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.source.managers.ChangesHelper;
import com.phonepe.platform.es.connector.source.managers.SourceReplicationManager;
import com.phonepe.platform.es.connector.source.managers.TasksManager;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpoint;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpointStore;
import com.phonepe.platform.es.connector.source.store.ZKCheckpoints;
import com.phonepe.platform.es.connector.source.tasks.AutoFollowTask;
import com.phonepe.platform.es.connector.source.tasks.MetadataReplicationTask;
import com.phonepe.platform.es.replicator.models.ClusterRole;
import com.phonepe.platform.es.replicator.models.EsGetTranslogChangesResponse;
import com.phonepe.platform.es.replicator.models.GetTranslogChangesRequest;
import com.phonepe.platform.es.replicator.models.RetainAndResetCheckpointsResult;
import com.phonepe.platform.es.replicator.models.ShardId;
import com.phonepe.platform.es.replicator.models.UpdateSettingsResponse;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;
import com.phonepe.platform.es.replicator.models.checkpoint.AllIndicesCheckpoints;
import com.phonepe.platform.es.replicator.models.checkpoint.IndexReplicationCheckpointsResetRequest;
import com.phonepe.platform.es.replicator.models.checkpoint.IndexReplicationCheckpointsResetResponse;
import com.phonepe.platform.es.replicator.models.checkpoint.ShardCheckpointResetResult;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewLatestShardRetentionLeaseSequenceResult;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewRetentionLeaseRequest;
import com.phonepe.platform.es.replicator.models.leases.ShardLeaseApplyResult;
import com.phonepe.platform.es.replicator.models.replication.ReplicationAction;
import com.phonepe.platform.es.replicator.models.replication.ReplicationCommand;
import com.phonepe.platform.es.replicator.models.replication.ReplicationCommandExecutionStatus;
import io.appform.signals.signals.ConsumingSyncSignal;
import java.io.IOException;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import lombok.Getter;
import lombok.NonNull;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import lombok.val;

@Slf4j
public class SourceReplicationManagerImpl implements SourceReplicationManager {
    private final TasksManager tasksManager;
    private final Injector injector;
    private final ReplicationClusterController replicationClusterController;
    private final ShardReplicationCheckpointStore checkpointStore;
    private final ESClient leaderEsClient;
    @Getter
    private final ConsumingSyncSignal<ReplicationCommand> onConnectorStateChange;
    private final ChangesHelper changesHelper;
    private final ReplicatorClusterInfo replicatorClusterInfo;

    @Inject
    public SourceReplicationManagerImpl(final TasksManager tasksManager,
                                        final Injector injector,
                                        final ReplicationClusterController replicationClusterController,
                                        final ShardReplicationCheckpointStore checkpointStore,
                                        final ESClient leaderEsClient,
                                        final ChangesHelper changesHelper,
                                        final ReplicatorClusterInfo replicatorClusterInfo) {
        this.tasksManager = tasksManager;
        this.injector = injector;
        this.replicationClusterController = replicationClusterController;
        this.checkpointStore = checkpointStore;
        this.leaderEsClient = leaderEsClient;
        this.changesHelper = changesHelper;
        this.replicatorClusterInfo = replicatorClusterInfo;
        this.replicationClusterController.registerCommandHandler(this::handleReplicationMetadataStateChange);
        this.onConnectorStateChange = new ConsumingSyncSignal<>();
    }

    @Override
    public ReplicationCommandExecutionStatus startReplication() {
        ReplicationCommand replicationCommand = ReplicationCommand.builder()
                .state(ReplicationAction.START)
                .updatedAt(new Date())
                .build();

        return replicationClusterController.execute(replicationCommand);
    }

    @Override
    public ReplicationCommandExecutionStatus stopReplication() {
        ReplicationCommand replicationCommand = ReplicationCommand.builder()
                .state(ReplicationAction.STOP)
                .updatedAt(new Date())
                .build();

        return replicationClusterController.execute(replicationCommand);
    }

    @Override
    public Optional<ZKCheckpoints> getAllZKCheckpoints() {
        return checkpointStore.getAllZKCheckpoints();
    }

    @Override
    public List<IndexReplicationCheckpointsResetResponse> resetIndexReplicationCheckpoints(
        @NonNull final List<IndexReplicationCheckpointsResetRequest> requests) {

        return requests.stream().map(
            request -> {
                List<ShardCheckpointResetResult> result = request.getCheckpoints().stream().map(
                    shardCheckpoint -> {
                        final ShardId shardId =
                            ShardId.of(request.getIndexName(), shardCheckpoint.getShardId());

                        final long epoch = checkpointStore.incrementEpoch(shardId);

                        ShardReplicationCheckpoint checkpoint = ShardReplicationCheckpoint.builder()
                            .shardId(shardId)
                            .sequence(shardCheckpoint.getSequenceNo())
                            .timestamp(System.currentTimeMillis())
                            .epoch(epoch)
                            .build();

                        boolean updated = checkpointStore.saveCheckpoint(checkpoint);
                        log.info("Resetting checkpoint ShardID: {}, Seq: {}, Epoch: {}",
                            checkpoint.getShardId(), checkpoint.getSequence(), checkpoint.getEpoch());

                        return ShardCheckpointResetResult.builder()
                            .status(updated)
                            .shardId(shardCheckpoint.getShardId())
                            .build();

                    }).collect(Collectors.toList());

                return IndexReplicationCheckpointsResetResponse.builder()
                    .indexName(request.getIndexName())
                    .result(result)
                    .build();

            }).collect(Collectors.toList());
    }

    @Override
    public AllIndicesCheckpoints getAllIndicesCheckpointsInfo() throws IOException {
        return leaderEsClient.getAllIndicesCheckpoints();
    }

    private void handleReplicationMetadataStateChange(ReplicationCommand replicationCommand) {
        log.info("State changed {}", replicationCommand);
        replicationCommand.getState().accept(new ReplicationAction.ReplicationStateVisitor<Void>() {
            @Override
            public Void visitStart() {
                handleStartReplication();
                return null;
            }

            @Override
            public Void visitStop() {
                handleStopReplication(replicationCommand);
                return null;
            }
        });
    }

    @Override
    @SneakyThrows
    public TranslogChanges getTranslogChanges(GetTranslogChangesRequest changesRequest) {

        EsGetTranslogChangesResponse response = leaderEsClient.getShardTranslogs(changesRequest);

        return TranslogChanges.builder()
            .indexName(changesRequest.getIndexName())
            .shardId(changesRequest.getShardId())
            .connectorSentTimestamp(System.currentTimeMillis())
            .translogs(response.getChanges())
            .maxSeqNoOfUpdatesOrDeletes(response.getMaxSeqNoOfUpdatesOrDeletes())
            .build();
    }

    @Override
    public WriteResult replayTranslogChanges(GetTranslogChangesRequest changesRequest) {
        return changesHelper.replayChanges(changesRequest);
    }

    @Override
    public ReplicationAction getReplicationStatus() {
        return replicationClusterController.getReplicationStatus();
    }

    private synchronized void handleStartReplication() {
        log.info("Starting replication");
        try {
            AutoFollowTask autoFollowTask = injector.getInstance(AutoFollowTask.class);
            MetadataReplicationTask metadataReplicationTask = injector.getInstance(MetadataReplicationTask.class);
            tasksManager.schedule(autoFollowTask);
            tasksManager.schedule(metadataReplicationTask);
            log.info("AutoFollowTask and MetadataReplicationTask scheduled successfully");
        } catch (Exception e) {
            log.error("Failed to start replication tasks — will retry on next command poll", e);
        }
    }

    private synchronized void handleStopReplication(ReplicationCommand replicationCommand){
        log.info("Stopping replication");
        onConnectorStateChange.dispatch(replicationCommand);
    }

    @Override
    public UpdateSettingsResponse addClusterTypeToSettings(String indexNamePattern, ClusterRole clusterRole) throws IOException {
        Map<String, Object> settings = new HashMap<>();
        settings.put(INDEX_REPLICATION_ROLE, clusterRole.name());
        return leaderEsClient.updateSettings(indexNamePattern, settings);
    }

    @Override
    public void addOrRenewRetentionLease(AddOrRenewRetentionLeaseRequest leaseRequest) throws IOException {
        leaderEsClient.addOrRenewRetentionLease(leaseRequest);
    }

    @Override
    public AddOrRenewLatestShardRetentionLeaseSequenceResult retainLatestCheckpoints(String clusterId, String... indices) throws IOException {
        return leaderEsClient.retainLatestCheckpoints(clusterId, indices);
    }

    @Override
    public RetainAndResetCheckpointsResult retainAndResetReplicationCheckpoints(String... indices) throws IOException {
        val retentionResult = retainLatestCheckpoints(replicatorClusterInfo.getClusterId(), indices);
        val failed = retentionResult.getResult().stream()
                .filter(x -> !x.isSuccess())
                .collect(Collectors.toList());

        if (!failed.isEmpty()) {
            return RetainAndResetCheckpointsResult.builder()
                    .success(false)
                    .failedReason("RETENTION_LEASE_APPLY_FAILURE")
                    .failedDueToReplicationCheckpointResetFailure(failed)
                    .build();
        }


        val resetCheckpointsRequest = retentionResult.getResult().stream()
                .collect(Collectors.groupingBy(ShardLeaseApplyResult::getIndexName)).entrySet().stream()
                .map(SourceReplicationManagerImpl::toCheckpointResetRequest)
                .collect(Collectors.toList());

        val checkpointsResetResult = resetIndexReplicationCheckpoints(resetCheckpointsRequest);

        val countFailed = checkpointsResetResult.stream().flatMap(x -> x.getResult().stream())
                .filter(y -> !y.isStatus())
                .count();

        if (countFailed > 0) {
            return RetainAndResetCheckpointsResult.builder()
                    .success(false)
                    .failedReason("REPLICATION_CHECKPOINTS_RESET_FAILURE")
                    .replicationCheckpointsResetResponses(checkpointsResetResult)
                    .build();
        }

        return RetainAndResetCheckpointsResult.builder()
                .success(true)
                .leaseApplyResponses(retentionResult.getResult())
                .replicationCheckpointsResetResponses(checkpointsResetResult)
                .build();
    }

    private static IndexReplicationCheckpointsResetRequest toCheckpointResetRequest(Map.Entry<String, List<ShardLeaseApplyResult>> entry) {
        return IndexReplicationCheckpointsResetRequest.builder()
                .indexName(entry.getKey())
                .checkpoints(entry.getValue().stream()
                        .map(leaseApplyResult -> IndexReplicationCheckpointsResetRequest.ShardCheckpoint.builder()
                                .sequenceNo(leaseApplyResult.getRetainedSequenceNumber())
                                .shardId(leaseApplyResult.getShardId())
                                .build())
                        .collect(Collectors.toList()))
                .build();
    }

}
