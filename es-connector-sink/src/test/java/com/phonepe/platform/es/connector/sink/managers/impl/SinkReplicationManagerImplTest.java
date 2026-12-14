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

import com.phonepe.plaftorm.es.replicator.commons.cluster.LeaderElector;
import com.phonepe.plaftorm.es.replicator.commons.cluster.ReplicationClusterController;
import com.phonepe.plaftorm.es.replicator.commons.job.Job;
import com.phonepe.plaftorm.es.replicator.commons.job.JobExecutor;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.sink.HousekeepingService;
import com.phonepe.platform.es.connector.sink.SinkConnectorConfig;
import com.phonepe.platform.es.connector.sink.exceptions.InvalidTokenException;
import com.phonepe.platform.es.connector.sink.security.TokenEncryptionManager;
import com.phonepe.platform.es.connector.sink.tasks.MetadataHandlerTask;
import com.phonepe.platform.es.connector.sink.tasks.ReplicationLagMonitorTask;
import com.phonepe.platform.es.connector.sink.tasks.ReplicationTask;
import com.phonepe.platform.es.replicator.models.ClusterRole;
import com.phonepe.platform.es.replicator.models.EsGetTranslogChangesResponse;
import com.phonepe.platform.es.replicator.models.UpdateSettingsResponse;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;
import com.phonepe.platform.es.replicator.models.checkpoint.AllIndicesCheckpoints;
import com.phonepe.platform.es.replicator.models.checkpoint.IndexReplicationCheckpointsResetRequest;
import com.phonepe.platform.es.replicator.models.replication.ReplicationAction;
import com.phonepe.platform.es.replicator.models.replication.ReplicationCommand;
import com.phonepe.platform.es.replicator.models.replication.ReplicationCommandExecutionStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.phonepe.plaftorm.es.replicator.commons.utils.CommonUtility.INDEX_REPLICATION_ROLE;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class SinkReplicationManagerImplTest {

    @Mock
    private JobExecutor<Void> jobExecutor;
    @Mock
    private ReplicationTask replicationTask;
    @Mock
    private MetadataHandlerTask metadataHandlerTask;
    @Mock
    private ReplicationClusterController replicationClusterController;
    @Mock
    private ESClient esClient;
    @Mock
    private HousekeepingService housekeepingService;
    @Mock
    private TokenEncryptionManager tokenEncryptionManager;
    @Mock
    private ESClient sourceEsClient;
    @Mock
    private SinkConnectorConfig sinkConnectorConfig;
    @Mock
    private ReplicationLagMonitorTask replicationLagMonitorTask;
    @Mock
    private LeaderElector leaderElector;

    private SinkReplicationManagerImpl sinkReplicationManager;

    @BeforeEach
    void setUp() throws Exception {
        sinkReplicationManager = new SinkReplicationManagerImpl(
                jobExecutor,
                replicationTask,
                metadataHandlerTask,
                replicationClusterController,
                esClient,
                housekeepingService,
                tokenEncryptionManager,
                sourceEsClient,
                sinkConnectorConfig,
                replicationLagMonitorTask,
                leaderElector
        );
    }

    @Test
    void constructorRegistersHandlersAndStartsLeaderElection() throws Exception {
        verify(replicationClusterController).registerCommandHandler(any());
        verify(leaderElector).onLeadershipAcquired(any());
        verify(leaderElector).onNotALeader(any());
        verify(leaderElector).start();
    }

    @Test
    void constructorFailsFastWhenLeaderElectionFailsToStart() throws Exception {
        doThrow(new IllegalStateException("zookeeper unavailable")).when(leaderElector).start();

        assertThrows(IllegalStateException.class, () -> new SinkReplicationManagerImpl(
                jobExecutor,
                replicationTask,
                metadataHandlerTask,
                replicationClusterController,
                esClient,
                housekeepingService,
                tokenEncryptionManager,
                sourceEsClient,
                sinkConnectorConfig,
                replicationLagMonitorTask,
                leaderElector
        ));
    }

    @Test
    void startReplicationExecutesStartCommand() {
        final ReplicationCommandExecutionStatus status =
                ReplicationCommandExecutionStatus.builder().accepted(true).build();
        when(replicationClusterController.execute(any())).thenReturn(status);

        final ReplicationCommandExecutionStatus result = sinkReplicationManager.startReplication();

        assertSame(status, result);
        final ArgumentCaptor<ReplicationCommand> cmd = ArgumentCaptor.forClass(ReplicationCommand.class);
        verify(replicationClusterController).execute(cmd.capture());
        assertEquals(ReplicationAction.START, cmd.getValue().getState());
    }

    @Test
    void stopReplicationExecutesStopCommand() {
        final ReplicationCommandExecutionStatus status =
                ReplicationCommandExecutionStatus.builder().accepted(true).build();
        when(replicationClusterController.execute(any())).thenReturn(status);

        final ReplicationCommandExecutionStatus result = sinkReplicationManager.stopReplication();

        assertSame(status, result);
        final ArgumentCaptor<ReplicationCommand> cmd = ArgumentCaptor.forClass(ReplicationCommand.class);
        verify(replicationClusterController).execute(cmd.capture());
        assertEquals(ReplicationAction.STOP, cmd.getValue().getState());
    }

    @Test
    void getAllIndicesCheckpointsInfoDelegatesToEsClient() throws IOException {
        final AllIndicesCheckpoints checkpoints = AllIndicesCheckpoints.builder().build();
        when(esClient.getAllIndicesCheckpoints()).thenReturn(checkpoints);

        assertSame(checkpoints, sinkReplicationManager.getAllIndicesCheckpointsInfo());
        verify(esClient).getAllIndicesCheckpoints();
    }

    @Test
    void getAllIndicesSyncedCheckpointInfoTransformsEmptyCheckpoints() throws IOException {
        when(esClient.getAllIndicesCheckpoints()).thenReturn(
                AllIndicesCheckpoints.builder().checkpointsMetadata(Collections.emptyList()).build());

        final List<IndexReplicationCheckpointsResetRequest> result =
                sinkReplicationManager.getAllIndicesSyncedCheckpointInfo();

        assertTrue(result.isEmpty());
        verify(esClient).getAllIndicesCheckpoints();
    }

    @Test
    void replayTranslogChangesDelegatesToHousekeepingService() throws IOException {
        final TranslogChanges translogChanges = mock(TranslogChanges.class);

        sinkReplicationManager.replayTranslogChanges(translogChanges);

        verify(housekeepingService).replayTranslogChanges(translogChanges);
    }

    @Test
    void getReplicationStatusDelegatesToClusterController() {
        when(replicationClusterController.getReplicationStatus()).thenReturn(ReplicationAction.START);

        assertEquals(ReplicationAction.START, sinkReplicationManager.getReplicationStatus());
    }

    @Test
    void addClusterTypeToSettingsWritesRoleIntoSettings() throws IOException {
        final UpdateSettingsResponse response = mock(UpdateSettingsResponse.class);
        when(esClient.updateSettings(eq("orders-*"), anyMap())).thenReturn(response);

        final UpdateSettingsResponse actual =
                sinkReplicationManager.addClusterTypeToSettings("orders-*", ClusterRole.SINK);

        assertSame(response, actual);
        final ArgumentCaptor<Map<String, Object>> settings = ArgumentCaptor.forClass(Map.class);
        verify(esClient).updateSettings(eq("orders-*"), settings.capture());
        assertEquals(ClusterRole.SINK.name(), settings.getValue().get(INDEX_REPLICATION_ROLE));
    }

    @Test
    void testGetLargeTranslogFromDocument_Success() throws IOException {
        String docId = "doc_12345";
        String token = "valid_encrypted_token";
        String indexName = "large_translog_index";

        EsGetTranslogChangesResponse expectedResponse = new EsGetTranslogChangesResponse();

        doNothing().when(tokenEncryptionManager).validateToken(token, docId);
        when(sinkConnectorConfig.getLargeTranslogIndexName()).thenReturn(indexName);
        when(sourceEsClient.getTranslogFromDocument(indexName, docId)).thenReturn(expectedResponse);

        EsGetTranslogChangesResponse actualResponse = sinkReplicationManager.getLargeTranslogFromDocument(docId, token);

        assertNotNull(actualResponse);
        assertEquals(expectedResponse, actualResponse);
        verify(tokenEncryptionManager).validateToken(token, docId);
        verify(sourceEsClient).getTranslogFromDocument(indexName, docId);
    }

    @Test
    void testGetLargeTranslogFromDocument_MissingDocumentId() {
        String token = "any_token";

        IllegalArgumentException exception = assertThrows(IllegalArgumentException.class, () ->
            sinkReplicationManager.getLargeTranslogFromDocument(null, token)
        );

        assertTrue(exception.getMessage().contains("Missing required field"));
        verifyNoInteractions(tokenEncryptionManager);
        verifyNoInteractions(sourceEsClient);
    }

    @Test
    void testGetLargeTranslogFromDocument_EmptyDocumentId() {
        String token = "any_token";

        IllegalArgumentException exception = assertThrows(IllegalArgumentException.class, () ->
            sinkReplicationManager.getLargeTranslogFromDocument("", token)
        );

        assertTrue(exception.getMessage().contains("Missing required field"));
        verifyNoInteractions(tokenEncryptionManager);
        verifyNoInteractions(sourceEsClient);
    }

    @Test
    void testGetLargeTranslogFromDocument_InvalidToken() {
        String docId = "doc_12345";
        String token = "invalid_token";

        String errMsg = "Invalid or expired token provided for fetching large translog document";
        doThrow(new InvalidTokenException(errMsg)).when(tokenEncryptionManager).validateToken(token, docId);

        InvalidTokenException exception = assertThrows(InvalidTokenException.class, () ->
            sinkReplicationManager.getLargeTranslogFromDocument(docId, token)
        );

        assertEquals(errMsg, exception.getMessage());
        verify(tokenEncryptionManager).validateToken(token, docId);
        verifyNoInteractions(sourceEsClient);
    }

    @Test
    void testGetLargeTranslogFromDocument_ClientThrowsIOException() throws IOException {
        String docId = "doc_12345";
        String token = "valid_token";
        String indexName = "large_translog_index";


        doNothing().when(tokenEncryptionManager).validateToken(token, docId);
        when(sinkConnectorConfig.getLargeTranslogIndexName()).thenReturn(indexName);
        when(sourceEsClient.getTranslogFromDocument(anyString(), anyString()))
            .thenThrow(new IOException("Elasticsearch unavailable"));

        IOException exception = assertThrows(IOException.class, () ->
            sinkReplicationManager.getLargeTranslogFromDocument(docId, token)
        );

        assertEquals("Elasticsearch unavailable", exception.getMessage());
        verify(sourceEsClient).getTranslogFromDocument(indexName, docId);
    }

    @Test
    void startReplicationCommandSchedulesReplicationAndMetadataTasks() {
        final Consumer<ReplicationCommand> handler = captureCommandHandler();

        handler.accept(command(ReplicationAction.START));

        final ArgumentCaptor<List> jobs = ArgumentCaptor.forClass(List.class);
        final ArgumentCaptor<Consumer> resultHandler = ArgumentCaptor.forClass(Consumer.class);
        verify(jobExecutor).schedule(jobs.capture(), any(), resultHandler.capture());
        assertEquals(List.of(replicationTask, metadataHandlerTask), jobs.getValue());
        resultHandler.getValue().accept(null);
    }

    @Test
    void stopReplicationCommandCancelsReplicationAndMetadataTasks() {
        when(replicationTask.jobId()).thenReturn("replJob");
        when(metadataHandlerTask.jobId()).thenReturn("metaJob");
        final Consumer<ReplicationCommand> handler = captureCommandHandler();

        handler.accept(command(ReplicationAction.STOP));

        verify(jobExecutor).cancel("replJob");
        verify(jobExecutor).cancel("metaJob");
    }

    @Test
    void lagMonitorIsNotScheduledWhenLeaderButReplicationInactive() {
        final Runnable acquired = captureLeadershipAcquired();

        acquired.run();

        verify(jobExecutor, never()).schedule(anyList(), any(), any());
    }

    @Test
    void lagMonitorIsScheduledOnlyWhenLeaderAndReplicationActive() {
        final Consumer<ReplicationCommand> handler = captureCommandHandler();
        final Runnable acquired = captureLeadershipAcquired();

        acquired.run();
        handler.accept(command(ReplicationAction.START));

        final ArgumentCaptor<List> jobs = ArgumentCaptor.forClass(List.class);
        final ArgumentCaptor<Consumer> resultHandler = ArgumentCaptor.forClass(Consumer.class);
        verify(jobExecutor, atLeastOnce()).schedule(jobs.capture(), any(), resultHandler.capture());

        final List<List> scheduled = jobs.getAllValues();
        int lagIndex = -1;
        for (int i = 0; i < scheduled.size(); i++) {
            if (scheduled.get(i).equals(List.of(replicationLagMonitorTask))) {
                lagIndex = i;
            }
        }
        assertTrue(lagIndex >= 0, "Lag monitor job should have been scheduled on the leader");
        resultHandler.getAllValues().get(lagIndex).accept(null);
    }

    @Test
    void evaluateLagMonitorIsIdempotentAcrossRepeatedEvaluations() {
        final String lagJobId = "lagJob";
        final AtomicBoolean lagRunning = new AtomicBoolean(false);
        when(replicationLagMonitorTask.jobId()).thenReturn(lagJobId);
        when(jobExecutor.isJobRunning(lagJobId)).thenAnswer(inv -> lagRunning.get());
        doAnswer(inv -> {
            final List<Job<Void>> jobs = inv.getArgument(0);
            if (jobs.contains(replicationLagMonitorTask)) {
                lagRunning.set(true);
            }
            return null;
        }).when(jobExecutor).schedule(anyList(), any(), any());

        final Consumer<ReplicationCommand> handler = captureCommandHandler();
        final Runnable acquired = captureLeadershipAcquired();

        acquired.run();
        handler.accept(command(ReplicationAction.START));
        acquired.run();

        final ArgumentCaptor<List> jobs = ArgumentCaptor.forClass(List.class);
        verify(jobExecutor, atLeastOnce()).schedule(jobs.capture(), any(), any());
        final long lagSchedules = jobs.getAllValues().stream()
                .filter(list -> list.equals(List.of(replicationLagMonitorTask)))
                .count();
        assertEquals(1, lagSchedules, "Lag monitor should be scheduled exactly once despite repeated evaluations");
    }

    @Test
    void lagMonitorFollowsLeadershipAndReplicationTransitions() {
        final String lagJobId = "lagJob";
        final AtomicBoolean lagRunning = new AtomicBoolean(false);

        when(replicationLagMonitorTask.jobId()).thenReturn(lagJobId);
        when(replicationTask.jobId()).thenReturn("replJob");
        when(metadataHandlerTask.jobId()).thenReturn("metaJob");
        when(jobExecutor.isJobRunning(lagJobId)).thenAnswer(inv -> lagRunning.get());
        doAnswer(inv -> {
            final List<Job<Void>> jobs = inv.getArgument(0);
            if (jobs.contains(replicationLagMonitorTask)) {
                lagRunning.set(true);
            }
            return null;
        }).when(jobExecutor).schedule(anyList(), any(), any());
        doAnswer(inv -> {
            lagRunning.set(false);
            return null;
        }).when(jobExecutor).cancel(lagJobId);

        final Consumer<ReplicationCommand> handler = captureCommandHandler();
        final Runnable acquired = captureLeadershipAcquired();
        final Runnable lost = captureLeadershipLost();

        acquired.run();
        assertFalse(lagRunning.get());

        // Replication starts while leader -> monitor scheduled.
        handler.accept(command(ReplicationAction.START));
        assertTrue(lagRunning.get());

        // Leadership lost -> monitor cancelled.
        lost.run();
        assertFalse(lagRunning.get());

        // Leadership re-acquired while still replicating -> monitor scheduled again.
        acquired.run();
        assertTrue(lagRunning.get());

        // Replication stops -> monitor and replication tasks cancelled.
        handler.accept(command(ReplicationAction.STOP));
        assertFalse(lagRunning.get());
        verify(jobExecutor).cancel("replJob");
        verify(jobExecutor).cancel("metaJob");
        verify(jobExecutor, times(2)).cancel(lagJobId); // cancelled on leadership loss and on stop
    }

    private static ReplicationCommand command(final ReplicationAction action) {
        return ReplicationCommand.builder().state(action).build();
    }

    @SuppressWarnings("unchecked")
    private Consumer<ReplicationCommand> captureCommandHandler() {
        final ArgumentCaptor<Consumer<ReplicationCommand>> captor = ArgumentCaptor.forClass(Consumer.class);
        verify(replicationClusterController).registerCommandHandler(captor.capture());
        return captor.getValue();
    }

    private Runnable captureLeadershipAcquired() {
        final ArgumentCaptor<Runnable> captor = ArgumentCaptor.forClass(Runnable.class);
        verify(leaderElector).onLeadershipAcquired(captor.capture());
        return captor.getValue();
    }

    private Runnable captureLeadershipLost() {
        final ArgumentCaptor<Runnable> captor = ArgumentCaptor.forClass(Runnable.class);
        verify(leaderElector).onNotALeader(captor.capture());
        return captor.getValue();
    }
}