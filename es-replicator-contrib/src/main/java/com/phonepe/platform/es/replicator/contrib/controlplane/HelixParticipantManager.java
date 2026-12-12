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
import com.phonepe.platform.es.connector.source.controlplane.IndexResourceRegistry;
import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import com.phonepe.platform.es.replicator.contrib.exceptions.QuorumNotMetException;
import com.phonepe.platform.es.replicator.contrib.controlplane.models.HelixLiveInstancesResponse;
import com.phonepe.platform.es.replicator.contrib.controlplane.models.HelixIdealStateResource;
import com.phonepe.platform.es.replicator.contrib.controlplane.models.HelixIdealStateResponse;
import com.phonepe.platform.es.replicator.contrib.controlplane.models.HelixMaintenanceModeResponse;
import com.phonepe.platform.es.replicator.contrib.controlplane.models.HelixPartitionState;
import com.phonepe.platform.es.replicator.contrib.controlplane.models.HelixResourceState;
import com.phonepe.platform.es.replicator.contrib.controlplane.models.HelixViewResponse;
import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import com.phonepe.platform.es.replicator.models.ShardId;
import lombok.Getter;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.helix.HelixAdmin;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.helix.PropertyKey;
import org.apache.helix.constants.InstanceConstants;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.OnlineOfflineSMD;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

@Slf4j
public class HelixParticipantManager implements IndexResourceRegistry {

    public static final String STATE_MODEL_NAME = "OnlineOffline";
    private static final int REPLICA_COUNT = 1;
    private static final String HELIX_NOT_CONNECTED_MSG = "Helix not connected";

    private final String helixClusterName;
    @Getter
    private final String workerId;
    private final ShardReplicationStateModelFactory stateModelFactory;
    private final HelixManager helixManager;
    private final HelixAdmin admin;
    private final AtomicBoolean helixConnected = new AtomicBoolean(false);
    private final SourceEventsPublisher eventsPublisher;
    private final SourceConnectorConfig sourceConnectorConfig;
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2, r -> {
        Thread t = new Thread(r, "helix-scheduled-tasks");
        t.setDaemon(true);
        return t;
    });
    private ScheduledFuture<?> purgeJobFuture;
    private ScheduledFuture<?> discrepancyJobFuture;

    public HelixParticipantManager(final String workerId,
                                   final String helixClusterName,
                                   final ShardReplicationStateModelFactory stateModelFactory,
                                   final HelixAdmin admin,
                                   final HelixManager helixManager,
                                   final SourceEventsPublisher eventsPublisher,
                                   final SourceConnectorConfig sourceConnectorConfig) {
        this.helixClusterName = helixClusterName;
        this.workerId = workerId;
        this.stateModelFactory = stateModelFactory;
        this.admin = admin;
        this.helixManager = helixManager;
        this.eventsPublisher = eventsPublisher;
        this.sourceConnectorConfig = sourceConnectorConfig;
    }

    public void start() throws Exception {
        log.info("Starting Helix participant '{}' in cluster '{}'", workerId, helixClusterName);

        ensureClusterBootstrapped();

        helixManager.getStateMachineEngine()
                .registerStateModelFactory(STATE_MODEL_NAME, stateModelFactory);

        helixManager.connect();
        helixConnected.set(true);

        purgeJobFuture = scheduler.scheduleWithFixedDelay(
                this::purgeOfflineInstances,
                sourceConnectorConfig.getPurgeIntervalSeconds(),
                sourceConnectorConfig.getPurgeIntervalSeconds(),
                TimeUnit.SECONDS);
        log.info("Offline-instance purge cron scheduled every {}s (purgeAfter={}ms) for cluster '{}'",
                sourceConnectorConfig.getPurgeIntervalSeconds(), sourceConnectorConfig.getOfflineInstancePurgeAfterMs(), helixClusterName);

        discrepancyJobFuture = scheduler.scheduleWithFixedDelay(
                this::checkIdealExternalViewDiscrepancy,
                sourceConnectorConfig.getDiscrepancyCheckIntervalSeconds(),
                sourceConnectorConfig.getDiscrepancyCheckIntervalSeconds(),
                TimeUnit.SECONDS);
        log.info("Ideal-vs-ExternalView discrepancy check scheduled every {}s for cluster '{}'",
                sourceConnectorConfig.getDiscrepancyCheckIntervalSeconds(), helixClusterName);
    }

    private void ensureClusterBootstrapped() {
        admin.addCluster(helixClusterName, false);
        if (!admin.getInstancesInCluster(helixClusterName).contains(workerId)) {
            InstanceConfig instanceConfig = new InstanceConfig(workerId);
            instanceConfig.setInstanceOperation(
                    new InstanceConfig.InstanceOperation.Builder()
                            .setOperation(InstanceConstants.InstanceOperation.ENABLE)
                            .build());
            admin.addInstance(helixClusterName, instanceConfig);
            log.info("Registered Helix instance '{}' in cluster '{}'", workerId, helixClusterName);
        } else {
            log.info("Helix instance '{}' already registered in cluster '{}'", workerId, helixClusterName);
        }
    }

    public boolean updateHelixResources(@NonNull final List<EsIndexMetadata> esIndicesMetadata) {
        if (!helixConnected.get() || !helixManager.isLeader()) {
            log.debug("Worker '{}' is not connected or not the leader — skipping reconciliation", workerId);
            return false;
        }
        long startTime = System.currentTimeMillis();
        try {
            Set<String> liveMatchingIndexNames = esIndicesMetadata.stream()
                    .map(EsIndexMetadata::getIndexName)
                    .collect(Collectors.toSet());

            List<String> helixResources = admin.getResourcesInCluster(helixClusterName);

            if (liveMatchingIndexNames.isEmpty() && !helixResources.isEmpty()) {
                final String message = String.format("CRITICAL: ES returned 0 matching indices, but Helix has %d active resources. Aborting drop phase!", helixResources.size());
                log.error(message);
                eventsPublisher.fireHelixUpdateResourcesAbortedEvent(workerId, message);
                return false;
            }

            log.info("Reconciling Helix resources. Live matching indices: {}. Existing resources: {}",
                    liveMatchingIndexNames, helixResources);
            Set<String> existingResourceSet = new HashSet<>(helixResources);

            for (EsIndexMetadata im : esIndicesMetadata) {
                String resourceName = im.getIndexName();
                if (!existingResourceSet.contains(resourceName)) {
                    int numShards = (int) im.getNoOfShards();
                    admin.addResource(helixClusterName, resourceName, numShards,
                            STATE_MODEL_NAME, IdealState.RebalanceMode.FULL_AUTO.name());
                    final String message = String.format("Helix resource registered for index '%s' with %d shards", resourceName, numShards);
                    log.info(message);
                    eventsPublisher.fireHelixResourceRegisteredEvent(workerId, resourceName, numShards, message);
                    admin.rebalance(helixClusterName, resourceName, REPLICA_COUNT);
                }
            }

            for (String resource : helixResources) {
                if (!liveMatchingIndexNames.contains(resource)) {
                    admin.dropResource(helixClusterName, resource);
                    final String message = String.format("Helix resource dropped for index '%s' — index deleted or pattern no longer matches", resource);
                    eventsPublisher.fireHelixResourceDroppedEvent(workerId, resource, message);
                    log.info("Dropped Helix resource '{}' — index deleted or pattern no longer matches", resource);
                }
            }

            long duration = System.currentTimeMillis() - startTime;
            log.debug("Helix reconciliation took {} ms", duration);
            return true;
        } catch (Exception e) {
            log.error("Failed to reconcile Helix resources — will retry on next poll cycle", e);
            return false;
        }
    }

    @Override
    public Set<ShardId> getAssignedShardIds() {
        if (!helixConnected.get()) {
            log.debug("Helix not yet connected — returning empty assignments for worker '{}'", workerId);
            return Collections.emptySet();
        }

        try {
            ensureQuorumMet();

            Set<ShardId> assignedShardIds = new HashSet<>();
            List<String> resources = admin.getResourcesInCluster(helixClusterName);

            for (String resource : resources) {
                ExternalView externalView = admin.getResourceExternalView(helixClusterName, resource);

                if (externalView == null) {
                    log.debug("No ExternalView yet for resource '{}' — skipping", resource);
                    continue;
                }

                for (String partition : externalView.getPartitionSet()) {
                    Map<String, String> stateMap = externalView.getStateMap(partition);

                    if (stateMap != null && OnlineOfflineSMD.States.ONLINE.name().equals(stateMap.get(workerId))) {
                        ShardId shardId = ShardReplicationStateModel.toShardId(partition);
                        assignedShardIds.add(shardId);
                    }
                }
            }
            return assignedShardIds;
        } catch (QuorumNotMetException e) {
            log.error(e.getMessage());
            eventsPublisher.fireHelixQuorumNotMetEvent(e.getMessage());
            return Collections.emptySet();
        } catch (Exception e) {
            final String message = String.format("Failed to read Helix ExternalView assignments for worker '%s': %s", workerId, e.getMessage());
            log.error(message, e);
            eventsPublisher.fireHelixExternalViewReadFailedEvent(workerId, message);
            return Collections.emptySet();
        }
    }

    public boolean purgeOfflineInstances() {
        if (!helixConnected.get() || !helixManager.isLeader()) {
            log.debug("Worker '{}' is not connected or not the leader — skipping offline-instance purge", workerId);
            return false;
        }
        try {
            log.debug("Purging offline Helix instances in cluster '{}' (offline for > {}ms)", helixClusterName, sourceConnectorConfig.getOfflineInstancePurgeAfterMs());
            admin.purgeOfflineInstances(helixClusterName, sourceConnectorConfig.getOfflineInstancePurgeAfterMs());
            final String message = String.format(
                    "Purged offline Helix instances in cluster '%s' (offline for > %dms)", helixClusterName, sourceConnectorConfig.getOfflineInstancePurgeAfterMs());
            log.info(message);
            eventsPublisher.fireHelixOfflineInstancesPurgedEvent(workerId, message);
            return true;
        } catch (Exception e) {
            final String message = String.format(
                    "Failed to purge offline Helix instances in cluster '%s': %s", helixClusterName, e.getMessage());
            log.error(message, e);
            eventsPublisher.fireHelixOfflineInstancesPurgeFailedEvent(workerId, message);
            return false;
        }
    }

    public HelixViewResponse getExternalViews() {
        if (!helixConnected.get()) {
            log.debug("Helix not yet connected — cannot fetch external views");
            return new HelixViewResponse(Collections.emptyList());
        }
        List<HelixResourceState> resources = new ArrayList<>();
        for (String resource : admin.getResourcesInCluster(helixClusterName)) {
            ExternalView ev = admin.getResourceExternalView(helixClusterName, resource);
            List<HelixPartitionState> partitions = new ArrayList<>();
            if (ev != null) {
                for (String partition : ev.getPartitionSet()) {
                    partitions.add(toPartitionState(partition, ev.getStateMap(partition)));
                }
            }
            resources.add(HelixResourceState.builder()
                    .resourceName(resource)
                    .partitions(partitions)
                    .build());
        }
        return new HelixViewResponse(resources);
    }

    public HelixLiveInstancesResponse getLiveInstances() {
        if (!helixConnected.get()) {
            log.debug("Helix not yet connected — cannot fetch live instances");
            return new HelixLiveInstancesResponse(Collections.emptyList());
        } else {
            return new HelixLiveInstancesResponse(new ArrayList<>(getLiveInstanceNames()));
        }
    }

    public HelixIdealStateResponse getIdealState() {
        if (!helixConnected.get()) {
            log.debug("Helix not yet connected — cannot fetch ideal state");
            return new HelixIdealStateResponse(Collections.emptyList());
        } else {
            try {
                List<HelixIdealStateResource> resources = new ArrayList<>();
                for (final String resource : admin.getResourcesInCluster(helixClusterName)) {
                    IdealState is = admin.getResourceIdealState(helixClusterName, resource);
                    List<String> partitions = (is != null) ? new ArrayList<>(is.getPartitionSet()) : Collections.emptyList();
                    resources.add(HelixIdealStateResource.builder()
                            .resourceName(resource)
                            .partitions(partitions)
                            .build());
                }
                return new HelixIdealStateResponse(resources);
            } catch (final Exception e) {
                log.error("Exception Occurred while getting the idealState from helix", e);
                throw e;
            }
        }
    }

    public HelixMaintenanceModeResponse enableMaintenanceMode() {
        if (!helixConnected.get()) {
            return HelixMaintenanceModeResponse.builder()
                    .maintenanceMode(false)
                    .message(HELIX_NOT_CONNECTED_MSG)
                    .build();
        }
        try {
            admin.manuallyEnableMaintenanceMode(helixClusterName, true, null, null);
            log.info("Maintenance mode ENABLED for cluster '{}'", helixClusterName);
            return HelixMaintenanceModeResponse.builder()
                    .maintenanceMode(true)
                    .message("Maintenance mode enabled")
                    .build();
        } catch (Exception e) {
            log.error("Failed to enable maintenance mode for cluster '{}': {}", helixClusterName, e.getMessage(), e);
            throw e;
        }
    }

    public HelixMaintenanceModeResponse disableMaintenanceMode() {
        if (!helixConnected.get()) {
            return HelixMaintenanceModeResponse.builder()
                    .maintenanceMode(false)
                    .message(HELIX_NOT_CONNECTED_MSG)
                    .build();
        }
        try {
            admin.manuallyEnableMaintenanceMode(helixClusterName, false, "Maintenance mode disabled via API", null);
            log.info("Maintenance mode DISABLED for cluster '{}'", helixClusterName);
            return HelixMaintenanceModeResponse.builder()
                    .maintenanceMode(false)
                    .message("Maintenance mode disabled")
                    .build();
        } catch (Exception e) {
            log.error("Failed to disable maintenance mode for cluster '{}': {}", helixClusterName, e.getMessage(), e);
            throw e;
        }
    }

    public HelixMaintenanceModeResponse getMaintenanceModeStatus() {
        if (!helixConnected.get()) {
            return HelixMaintenanceModeResponse.builder()
                    .maintenanceMode(false)
                    .message(HELIX_NOT_CONNECTED_MSG)
                    .build();
        }
        try {
            boolean inMaintenance = admin.isInMaintenanceMode(helixClusterName);
            return HelixMaintenanceModeResponse.builder()
                    .maintenanceMode(inMaintenance)
                    .message(inMaintenance ? "Cluster is in maintenance mode" : "Cluster is not in maintenance mode")
                    .build();
        } catch (Exception e) {
            log.error("Failed to get maintenance mode status for cluster '{}': {}", helixClusterName, e.getMessage(), e);
            throw e;
        }
    }

    private void ensureQuorumMet() {
        int liveInstanceCount = getLiveInstanceNames().size();
        int minimumQuorum = sourceConnectorConfig.getMinimumQuorum();
        if (liveInstanceCount < minimumQuorum) {
            throw new QuorumNotMetException(String.format(
                    "Live instance count (%d) is below minimum quorum (%d) for cluster '%s'",
                    liveInstanceCount, minimumQuorum, helixClusterName));
        }
    }

    private List<String> getLiveInstanceNames() {
        HelixDataAccessor accessor = helixManager.getHelixDataAccessor();
        PropertyKey.Builder keyBuilder = accessor.keyBuilder();
        return accessor.getChildNames(keyBuilder.liveInstances());
    }

    public void stop() {
        if (purgeJobFuture != null) {
            purgeJobFuture.cancel(true);
        }
        if (discrepancyJobFuture != null) {
            discrepancyJobFuture.cancel(true);
        }
        scheduler.shutdownNow();
        if (helixManager != null && helixManager.isConnected()) {
            log.info("Disconnecting Helix CONTROLLER_PARTICIPANT '{}' from cluster '{}'", workerId, helixClusterName);
            helixManager.disconnect();
            helixConnected.set(false);
            log.info("Helix CONTROLLER_PARTICIPANT '{}' disconnected", workerId);
        }
    }

    private void checkIdealExternalViewDiscrepancy() {
        if (!helixConnected.get() || !helixManager.isLeader()) {
            log.debug("Helix is either not connected or not a leader — skipping discrepancy check");
        } else {
            try {
                List<String> discrepancies = new ArrayList<>();
                for (String resource : admin.getResourcesInCluster(helixClusterName)) {
                    collectResourceDiscrepancies(resource, discrepancies);
                }
                reportDiscrepancies(discrepancies);
            } catch (Exception e) {
                final String message = String.format(
                        "Failed to run IdealState/ExternalView discrepancy check for cluster '%s': %s",
                        helixClusterName, e.getMessage());
                log.error(message, e);
                eventsPublisher.fireHelixDiscrepancyCheckFailedEvent(workerId, message);
            }
        }
    }

    private void collectResourceDiscrepancies(final String resource, final List<String> discrepancies) {
        IdealState idealState = admin.getResourceIdealState(helixClusterName, resource);
        if (idealState != null) {
            ExternalView externalView = admin.getResourceExternalView(helixClusterName, resource);
            if (externalView == null) {
                for (String partition : idealState.getPartitionSet()) {
                    discrepancies.add(String.format("%s: partition missing in ExternalView", partition));
                }
            } else {
                Set<String> externalPartitions = externalView.getPartitionSet();
                for (final String partition : idealState.getPartitionSet()) {
                    if (!externalPartitions.contains(partition)) {
                        discrepancies.add(String.format("%s: partition missing in ExternalView", partition));
                    }
                }
            }
        }
    }

    private void reportDiscrepancies(List<String> discrepancies) {
        if (discrepancies.isEmpty()) {
            log.debug("No IdealState/ExternalView discrepancy found for cluster '{}'", helixClusterName);
        } else {
            int total = discrepancies.size();
            log.warn("IdealState/ExternalView discrepancy detected — {} issue(s) for cluster '{}'", total, helixClusterName);
            for (String discrepancy : discrepancies) {
                log.warn("Discrepancy: {}", discrepancy);
            }
            String eventMessage = String.format("IdealState/ExternalView discrepancy detected — %d", total);
            eventsPublisher.fireHelixIdealExternalViewDiscrepancyEvent(workerId, eventMessage);
        }
    }

    private HelixPartitionState toPartitionState(String partition, Map<String, String> stateMap) {
        Map.Entry<String, String> entry = (stateMap != null && !stateMap.isEmpty())
                ? stateMap.entrySet().iterator().next() : null;
        return HelixPartitionState.builder()
                .partitionName(partition)
                .instanceName(entry != null ? entry.getKey() : null)
                .build();
    }
}