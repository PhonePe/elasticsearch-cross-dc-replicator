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

package com.phonepe.platform.es.replicator.contrib.controlplane;

import com.phonepe.platform.es.connector.source.SourceConnectorConfig;
import com.phonepe.platform.es.connector.source.checkpoint.config.ReplicationCheckpointFlushStrategyConfig;
import com.phonepe.platform.es.connector.source.config.TasksConfig;
import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import com.phonepe.platform.es.replicator.contrib.controlplane.models.HelixIdealStateResponse;
import com.phonepe.platform.es.replicator.contrib.controlplane.models.HelixLiveInstancesResponse;
import com.phonepe.platform.es.replicator.contrib.controlplane.models.HelixMaintenanceModeResponse;
import com.phonepe.platform.es.replicator.contrib.controlplane.models.HelixViewResponse;
import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import com.phonepe.platform.es.replicator.models.ShardId;
import org.apache.helix.HelixAdmin;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.helix.PropertyKey;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class HelixParticipantManagerTest {

    private static final String CLUSTER = "test-cluster";
    private static final String WORKER_ID = "worker-1";

    @Mock private HelixAdmin admin;
    @Mock private HelixManager helixManager;
    @Mock private SourceEventsPublisher eventsPublisher;
    @Mock private ShardReplicationStateModelFactory stateModelFactory;
    @Mock private HelixDataAccessor dataAccessor;
    @Mock private PropertyKey.Builder keyBuilder;

    private SourceConnectorConfig connectorConfig;
    private HelixParticipantManager manager;

    @BeforeEach
    void setUp() {
        connectorConfig = SourceConnectorConfig.builder()
                .replicationCheckpointFlushStrategyConfig(mock(ReplicationCheckpointFlushStrategyConfig.class))
                .tasksConfig(mock(TasksConfig.class))
                .workerId(WORKER_ID)
                .purgeIntervalSeconds(3600L)
                .discrepancyCheckIntervalSeconds(120L)
                .offlineInstancePurgeAfterMs(86400000L)
                .minimumQuorum(1)
                .build();

        manager = new HelixParticipantManager(
                WORKER_ID, CLUSTER, stateModelFactory, admin, helixManager, eventsPublisher, connectorConfig);
    }


    @Test
    void testAllMethods_WhenNotConnected_ReturnSafeDefaults() {
        assertFalse(manager.updateHelixResources(Collections.emptyList()));
        assertTrue(manager.getAssignedShardIds().isEmpty());
        assertFalse(manager.purgeOfflineInstances());
        assertTrue(manager.getExternalViews().getResources().isEmpty());
        assertTrue(manager.getLiveInstances().getInstances().isEmpty());
        assertTrue(manager.getIdealState().getResources().isEmpty());

        HelixMaintenanceModeResponse enableResp = manager.enableMaintenanceMode();
        assertFalse(enableResp.isMaintenanceMode());
        assertEquals("Helix not connected", enableResp.getMessage());

        HelixMaintenanceModeResponse disableResp = manager.disableMaintenanceMode();
        assertFalse(disableResp.isMaintenanceMode());
        assertEquals("Helix not connected", disableResp.getMessage());

        HelixMaintenanceModeResponse statusResp = manager.getMaintenanceModeStatus();
        assertFalse(statusResp.isMaintenanceMode());
        assertEquals("Helix not connected", statusResp.getMessage());

        verify(admin, never()).getResourcesInCluster(anyString());
        verify(admin, never()).purgeOfflineInstances(anyString(), anyLong());
        verify(admin, never()).manuallyEnableMaintenanceMode(anyString(), any(Boolean.class), any(), any());
    }

    @Test
    void testUpdateHelixResources_WhenConnectedButNotLeader_ReturnsFalse() throws Exception {
        connectManager();
        when(helixManager.isLeader()).thenReturn(false);

        assertFalse(manager.updateHelixResources(Collections.emptyList()));
        verify(admin, never()).getResourcesInCluster(anyString());
    }

    @Test
    void testUpdateHelixResources_AddsNewResourceAndRebalances() throws Exception {
        connectManager();
        when(helixManager.isLeader()).thenReturn(true);
        when(admin.getResourcesInCluster(CLUSTER)).thenReturn(Collections.emptyList());

        EsIndexMetadata index = buildIndexMetadata("my-index", 3);
        assertTrue(manager.updateHelixResources(List.of(index)));

        verify(admin).addResource(eq(CLUSTER), eq("my-index"), eq(3),
                eq(HelixParticipantManager.STATE_MODEL_NAME),
                eq(IdealState.RebalanceMode.FULL_AUTO.name()));
        verify(admin).rebalance(eq(CLUSTER), eq("my-index"), eq(1));
        verify(eventsPublisher).fireHelixResourceRegisteredEvent(eq(WORKER_ID), eq("my-index"), eq(3), anyString());
    }

    @Test
    void testUpdateHelixResources_DropsStaleAndSkipsExistingResource() throws Exception {
        connectManager();
        when(helixManager.isLeader()).thenReturn(true);
        when(admin.getResourcesInCluster(CLUSTER)).thenReturn(List.of("existing-index", "stale-index"));

        EsIndexMetadata existing = buildIndexMetadata("existing-index", 2);
        EsIndexMetadata newIndex = buildIndexMetadata("new-index", 1);
        assertTrue(manager.updateHelixResources(List.of(existing, newIndex)));

        verify(admin, never()).addResource(eq(CLUSTER), eq("existing-index"), anyInt(), anyString(), anyString());
        verify(admin).addResource(eq(CLUSTER), eq("new-index"), eq(1), anyString(), anyString());
        verify(admin).dropResource(CLUSTER, "stale-index");
        verify(eventsPublisher).fireHelixResourceDroppedEvent(eq(WORKER_ID), eq("stale-index"), anyString());
    }

    @Test
    void testUpdateHelixResources_AbortsWhenEsReturnsZeroIndicesButHelixHasResources() throws Exception {
        connectManager();
        when(helixManager.isLeader()).thenReturn(true);
        when(admin.getResourcesInCluster(CLUSTER)).thenReturn(List.of("index-1", "index-2"));

        assertFalse(manager.updateHelixResources(Collections.emptyList()));
        verify(eventsPublisher).fireHelixUpdateResourcesAbortedEvent(eq(WORKER_ID), anyString());
        verify(admin, never()).dropResource(anyString(), anyString());
    }

    @Test
    void testUpdateHelixResources_ReturnsFalseOnException() throws Exception {
        connectManager();
        when(helixManager.isLeader()).thenReturn(true);
        when(admin.getResourcesInCluster(CLUSTER)).thenThrow(new RuntimeException("ZK error"));

        assertFalse(manager.updateHelixResources(List.of(buildIndexMetadata("idx", 1))));
    }

    @Test
    void testGetAssignedShardIds_ReturnsOnlyShardsOnlineForThisWorker() throws Exception {
        connectManager();
        stubLiveInstances(List.of(WORKER_ID));

        ExternalView ev = mock(ExternalView.class);
        when(admin.getResourcesInCluster(CLUSTER)).thenReturn(List.of("my-index"));
        when(admin.getResourceExternalView(CLUSTER, "my-index")).thenReturn(ev);
        when(ev.getPartitionSet()).thenReturn(Set.of("my-index_0", "my-index_1", "my-index_2"));
        when(ev.getStateMap("my-index_0")).thenReturn(Map.of(WORKER_ID, "ONLINE"));
        when(ev.getStateMap("my-index_1")).thenReturn(Map.of(WORKER_ID, "OFFLINE"));
        when(ev.getStateMap("my-index_2")).thenReturn(Map.of("other-worker", "ONLINE"));

        Set<ShardId> result = manager.getAssignedShardIds();

        assertEquals(1, result.size());
        assertTrue(result.contains(ShardId.of("my-index", 0)));
        assertFalse(result.contains(ShardId.of("my-index", 1)));
        assertFalse(result.contains(ShardId.of("my-index", 2)));
    }

    @Test
    void testGetAssignedShardIds_WhenQuorumNotMet_ReturnsEmptyAndFiresEvent() throws Exception {
        connectorConfig = SourceConnectorConfig.builder()
                .replicationCheckpointFlushStrategyConfig(mock(ReplicationCheckpointFlushStrategyConfig.class))
                .tasksConfig(mock(TasksConfig.class))
                .workerId(WORKER_ID)
                .minimumQuorum(5)
                .purgeIntervalSeconds(3600L)
                .discrepancyCheckIntervalSeconds(120L)
                .offlineInstancePurgeAfterMs(86400000L)
                .build();
        manager = new HelixParticipantManager(
                WORKER_ID, CLUSTER, stateModelFactory, admin, helixManager, eventsPublisher, connectorConfig);
        connectManager();
        stubLiveInstances(List.of("worker-1"));

        assertTrue(manager.getAssignedShardIds().isEmpty());
        verify(eventsPublisher).fireHelixQuorumNotMetEvent(anyString());
    }

    @Test
    void testGetAssignedShardIds_WhenExternalViewReadFails_ReturnsEmptyAndFiresEvent() throws Exception {
        connectManager();
        stubLiveInstances(List.of(WORKER_ID));
        when(admin.getResourcesInCluster(CLUSTER)).thenThrow(new RuntimeException("ZK timeout"));

        assertTrue(manager.getAssignedShardIds().isEmpty());
        verify(eventsPublisher).fireHelixExternalViewReadFailedEvent(eq(WORKER_ID), anyString());
    }

    @Test
    void testPurgeOfflineInstances_WhenNotLeader_ReturnsFalse() throws Exception {
        connectManager();
        when(helixManager.isLeader()).thenReturn(false);

        assertFalse(manager.purgeOfflineInstances());
        verify(admin, never()).purgeOfflineInstances(anyString(), anyLong());
    }

    @Test
    void testPurgeOfflineInstances_Success_PurgesAndFiresEvent() throws Exception {
        connectManager();
        when(helixManager.isLeader()).thenReturn(true);

        assertTrue(manager.purgeOfflineInstances());
        verify(admin).purgeOfflineInstances(CLUSTER, connectorConfig.getOfflineInstancePurgeAfterMs());
        verify(eventsPublisher).fireHelixOfflineInstancesPurgedEvent(eq(WORKER_ID), anyString());
    }

    @Test
    void testPurgeOfflineInstances_OnException_ReturnsFalseAndFiresFailureEvent() throws Exception {
        connectManager();
        when(helixManager.isLeader()).thenReturn(true);
        org.mockito.Mockito.doThrow(new RuntimeException("ZK error"))
                .when(admin).purgeOfflineInstances(anyString(), anyLong());

        assertFalse(manager.purgeOfflineInstances());
        verify(eventsPublisher).fireHelixOfflineInstancesPurgeFailedEvent(eq(WORKER_ID), anyString());
    }

    @Test
    void testGetExternalViews_ReturnsPartitionsWithInstanceAssignment() throws Exception {
        connectManager();
        ExternalView ev = mock(ExternalView.class);
        when(admin.getResourcesInCluster(CLUSTER)).thenReturn(List.of("idx"));
        when(admin.getResourceExternalView(CLUSTER, "idx")).thenReturn(ev);
        when(ev.getPartitionSet()).thenReturn(Set.of("idx_0"));
        when(ev.getStateMap("idx_0")).thenReturn(Map.of(WORKER_ID, "ONLINE"));

        HelixViewResponse response = manager.getExternalViews();

        assertEquals(1, response.getResources().size());
        assertEquals("idx", response.getResources().get(0).getResourceName());
        assertEquals("idx_0", response.getResources().get(0).getPartitions().get(0).getPartitionName());
        assertEquals(WORKER_ID, response.getResources().get(0).getPartitions().get(0).getInstanceName());
    }

    @Test
    void testGetExternalViews_NullExternalView_ReturnsEmptyPartitions() throws Exception {
        connectManager();
        when(admin.getResourcesInCluster(CLUSTER)).thenReturn(List.of("idx"));
        when(admin.getResourceExternalView(CLUSTER, "idx")).thenReturn(null);

        HelixViewResponse response = manager.getExternalViews();

        assertEquals(1, response.getResources().size());
        assertTrue(response.getResources().get(0).getPartitions().isEmpty());
    }

    @Test
    void testGetLiveInstances_ReturnsAllLiveInstanceNames() throws Exception {
        connectManager();
        stubLiveInstances(List.of("worker-1", "worker-2", "worker-3"));

        HelixLiveInstancesResponse response = manager.getLiveInstances();

        assertEquals(3, response.getInstances().size());
        assertTrue(response.getInstances().containsAll(List.of("worker-1", "worker-2", "worker-3")));
    }

    @Test
    void testGetIdealState_ReturnsPartitionsForEachResource() throws Exception {
        connectManager();
        IdealState is = mock(IdealState.class);
        when(admin.getResourcesInCluster(CLUSTER)).thenReturn(List.of("idx"));
        when(admin.getResourceIdealState(CLUSTER, "idx")).thenReturn(is);
        when(is.getPartitionSet()).thenReturn(Set.of("idx_0", "idx_1"));

        HelixIdealStateResponse response = manager.getIdealState();

        assertEquals(1, response.getResources().size());
        assertEquals("idx", response.getResources().get(0).getResourceName());
        assertEquals(2, response.getResources().get(0).getPartitions().size());
    }

    @Test
    void testGetIdealState_NullIdealState_ReturnsEmptyPartitions() throws Exception {
        connectManager();
        when(admin.getResourcesInCluster(CLUSTER)).thenReturn(List.of("idx"));
        when(admin.getResourceIdealState(CLUSTER, "idx")).thenReturn(null);

        assertTrue(manager.getIdealState().getResources().get(0).getPartitions().isEmpty());
    }

    @Test
    void testEnableMaintenanceMode_CallsAdminAndReturnsTrue() throws Exception {
        connectManager();

        HelixMaintenanceModeResponse response = manager.enableMaintenanceMode();

        assertTrue(response.isMaintenanceMode());
        verify(admin).manuallyEnableMaintenanceMode(eq(CLUSTER), eq(true), any(), any());
    }

    @Test
    void testDisableMaintenanceMode_CallsAdminAndReturnsFalse() throws Exception {
        connectManager();

        HelixMaintenanceModeResponse response = manager.disableMaintenanceMode();

        assertFalse(response.isMaintenanceMode());
        verify(admin).manuallyEnableMaintenanceMode(eq(CLUSTER), eq(false), anyString(), any());
    }

    @Test
    void testGetMaintenanceModeStatus_ReflectsCurrentState() throws Exception {
        connectManager();
        when(admin.isInMaintenanceMode(CLUSTER)).thenReturn(true);
        assertTrue(manager.getMaintenanceModeStatus().isMaintenanceMode());

        when(admin.isInMaintenanceMode(CLUSTER)).thenReturn(false);
        assertFalse(manager.getMaintenanceModeStatus().isMaintenanceMode());
    }

    @Test
    void testStop_DisconnectsWhenConnected_SkipsWhenNot() throws Exception {
        connectManager();
        when(helixManager.isConnected()).thenReturn(true);

        manager.stop();

        verify(helixManager).disconnect();
    }

    @Test
    void testStop_DoesNotDisconnectWhenHelixManagerNotConnected() throws Exception {
        connectManager();
        when(helixManager.isConnected()).thenReturn(false);

        manager.stop();

        verify(helixManager, never()).disconnect();
    }

    private void connectManager() throws Exception {
        when(admin.getInstancesInCluster(CLUSTER)).thenReturn(Collections.emptyList());
        org.apache.helix.participant.StateMachineEngine engine =
                mock(org.apache.helix.participant.StateMachineEngine.class);
        when(helixManager.getStateMachineEngine()).thenReturn(engine);
        manager.start();
    }

    private void stubLiveInstances(List<String> instances) {
        PropertyKey liveInstancesKey = mock(PropertyKey.class);
        when(helixManager.getHelixDataAccessor()).thenReturn(dataAccessor);
        when(dataAccessor.keyBuilder()).thenReturn(keyBuilder);
        when(keyBuilder.liveInstances()).thenReturn(liveInstancesKey);
        when(dataAccessor.getChildNames(liveInstancesKey)).thenReturn(instances);
    }

    private EsIndexMetadata buildIndexMetadata(String indexName, int shards) {
        return EsIndexMetadata.builder()
                .indexName(indexName)
                .indexUUID(indexName + "-uuid")
                .noOfShards(shards)
                .noOfReplicas(1)
                .state("OPEN")
                .build();
    }
}


