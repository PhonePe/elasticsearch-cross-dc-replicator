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

package com.phonepe.platform.es.connector.sink.managers.impl;

import com.google.common.collect.Lists;
import com.google.inject.Inject;
import com.google.inject.name.Named;
import com.phonepe.plaftorm.es.replicator.commons.cluster.ReplicationClusterController;
import com.phonepe.plaftorm.es.replicator.commons.job.JobExecutor;
import com.phonepe.plaftorm.es.replicator.commons.job.VoidResponseCombiner;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.sink.HousekeepingService;
import com.phonepe.platform.es.connector.sink.SinkConnectorConfig;
import com.phonepe.platform.es.connector.sink.managers.ReplicationManager;
import com.phonepe.platform.es.connector.sink.security.TokenEncryptionManager;
import com.phonepe.platform.es.connector.sink.tasks.MetadataHandlerTask;
import com.phonepe.platform.es.connector.sink.tasks.ReplicationTask;
import com.phonepe.platform.es.connector.sink.utils.SinkUtils;
import com.phonepe.platform.es.replicator.models.ClusterRole;
import com.phonepe.platform.es.replicator.models.EsGetTranslogChangesResponse;
import com.phonepe.platform.es.replicator.models.UpdateSettingsResponse;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;
import com.phonepe.platform.es.replicator.models.checkpoint.AllIndicesCheckpoints;
import com.phonepe.platform.es.replicator.models.checkpoint.IndexReplicationCheckpointsResetRequest;
import com.phonepe.platform.es.replicator.models.replication.ReplicationAction;
import com.phonepe.platform.es.replicator.models.replication.ReplicationCommand;
import com.phonepe.platform.es.replicator.models.replication.ReplicationCommandExecutionStatus;
import lombok.extern.slf4j.Slf4j;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import static com.phonepe.plaftorm.es.replicator.commons.utils.CommonUtility.INDEX_REPLICATION_ROLE;

@Slf4j
public class SinkReplicationManagerImpl implements ReplicationManager {
    private final JobExecutor<Void> jobExecutor;
    private final ReplicationTask replicationTask;
    private final MetadataHandlerTask metadataHandlerTask;
    private final ReplicationClusterController replicationClusterController;
    private final ESClient esClient;
    private final HousekeepingService housekeepingService;
    private final TokenEncryptionManager tokenEncryptionManager;
    private final ESClient sourceEsClient;
    private final SinkConnectorConfig sinkConnectorConfig;

    @Inject
    @SuppressWarnings("java:S107") // Constructor has 9 parameters (max allowed is 7)
    public SinkReplicationManagerImpl(final JobExecutor<Void> jobExecutor,
                                      final ReplicationTask replicationTask,
                                      final MetadataHandlerTask metadataHandlerTask,
                                      final ReplicationClusterController replicationClusterController,
                                      final ESClient esClient,
                                      final HousekeepingService housekeepingService,
                                      final TokenEncryptionManager tokenEncryptionManager,
                                      @Named("sourceEsClient") final ESClient sourceEsClient,
                                      final SinkConnectorConfig sinkConnectorConfig) {
        this.jobExecutor = jobExecutor;
        this.replicationTask = replicationTask;
        this.metadataHandlerTask = metadataHandlerTask;
        this.replicationClusterController = replicationClusterController;
        this.esClient = esClient;
        this.housekeepingService = housekeepingService;
        this.tokenEncryptionManager = tokenEncryptionManager;
        this.sourceEsClient = sourceEsClient;
        this.sinkConnectorConfig = sinkConnectorConfig;
        this.replicationClusterController.registerCommandHandler(this::handleReplicationMetadataStateChange);
    }

    @Override
    public ReplicationCommandExecutionStatus startReplication() {
        ReplicationCommand replicationCommand = ReplicationCommand.builder()
                .state(ReplicationAction.START)
                .build();

        return replicationClusterController.execute(replicationCommand);
    }

    @Override
    public ReplicationCommandExecutionStatus stopReplication() {
        ReplicationCommand replicationCommand = ReplicationCommand.builder()
                .state(ReplicationAction.STOP)
                .build();

        return replicationClusterController.execute(replicationCommand);
    }

    @Override
    public AllIndicesCheckpoints getAllIndicesCheckpointsInfo() throws IOException {
        return esClient.getAllIndicesCheckpoints();
    }

    @Override
    public List<IndexReplicationCheckpointsResetRequest> getAllIndicesSyncedCheckpointInfo()
        throws IOException {
        return SinkUtils.transformToShardCheckpointDto(esClient.getAllIndicesCheckpoints());
    }

    @Override
    public void replayTranslogChanges(TranslogChanges translogChanges) throws IOException {
        housekeepingService.replayTranslogChanges(translogChanges);
    }

    @Override
    public ReplicationAction getReplicationStatus() {
        return replicationClusterController.getReplicationStatus();
    }

    private synchronized void handleStartReplication() {
        log.info("Starting replication");
        jobExecutor.schedule(Lists.newArrayList(replicationTask, metadataHandlerTask),
                new VoidResponseCombiner(),
                x -> log.info("Completed task")
        );
    }

    private synchronized void handleStopReplication() {
        log.info("Stopping replication");
        jobExecutor.cancel(replicationTask.jobId());
        jobExecutor.cancel(metadataHandlerTask.jobId());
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
                handleStopReplication();
                return null;
            }
        });
    }

    @Override
    public UpdateSettingsResponse addClusterTypeToSettings(String indexNamePattern, ClusterRole clusterRole) throws IOException {
        Map<String, Object> settings = new HashMap<>();
        settings.put(INDEX_REPLICATION_ROLE, clusterRole.name());
        return esClient.updateSettings(indexNamePattern, settings);
    }

    @Override
    public EsGetTranslogChangesResponse getLargeTranslogFromDocument(final String documentId,
                                                                     final String requestToken) throws IOException {
        if (documentId == null || documentId.isEmpty()) {
            throw new IllegalArgumentException(String.format("Missing required field - %s", SinkUtils.LARGE_TRANSLOG_DOCUMENT_ID));
        } else {
            tokenEncryptionManager.validateToken(requestToken, documentId);
            return sourceEsClient.getTranslogFromDocument(sinkConnectorConfig.getLargeTranslogIndexName(), documentId);
        }
    }
}
