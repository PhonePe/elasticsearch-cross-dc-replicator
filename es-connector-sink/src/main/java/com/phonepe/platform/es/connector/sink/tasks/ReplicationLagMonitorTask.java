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

package com.phonepe.platform.es.connector.sink.tasks;

import com.codahale.metrics.MetricRegistry;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.google.inject.name.Named;
import com.phonepe.plaftorm.es.replicator.commons.job.JobContext;
import com.phonepe.plaftorm.es.replicator.commons.job.JobResponseCombiner;
import com.phonepe.plaftorm.es.replicator.commons.job.PollingJob;
import com.phonepe.plaftorm.es.replicator.commons.job.PollingJobType;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.sink.config.ReplicationLagMonitorTaskConfig;
import com.phonepe.platform.es.connector.sink.events.SinkEventsPublisher;
import com.phonepe.platform.es.replicator.models.checkpoint.AllIndicesCheckpoints;
import com.phonepe.platform.es.replicator.models.checkpoint.IndexCheckpoints;
import com.phonepe.platform.es.replicator.models.checkpoint.ShardCheckpoint;
import com.phonepe.platform.es.replicator.models.checkpoint.ShardLagTracker;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.events.models.ReplicationLagReportEvent;
import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;


@Slf4j
@Singleton
public class ReplicationLagMonitorTask extends PollingJob<Void> {

    private final ESClient sinkEsClient;
    private final ESClient sourceEsClient;
    private final SinkEventsPublisher sinkEventsPublisher;
    private final ReplicationLagMonitorTaskConfig taskConfig;


    private final Map<String, ShardLagTracker> activeLagTrackers = new ConcurrentHashMap<>();

    @Inject
    public ReplicationLagMonitorTask(final ESClient sinkEsClient,
                                     @Named("sourceEsClient") final ESClient sourceEsClient,
                                     final SinkEventsPublisher sinkEventsPublisher,
                                     final MetricRegistry metricRegistry,
                                     final ReplicatorClusterInfo replicatorClusterInfo,
                                     final ReplicationLagMonitorTaskConfig taskConfig) {
        super(PollingJobType.REPLICATION_LAG_MONITOR, taskConfig.getPollConfig(), metricRegistry, replicatorClusterInfo);
        this.sinkEsClient = sinkEsClient;
        this.sourceEsClient = sourceEsClient;
        this.sinkEventsPublisher = sinkEventsPublisher;
        this.taskConfig = taskConfig;
    }


    @Override
    public String jobId() {
        return ReplicationLagMonitorTask.class.getSimpleName();
    }

    @Override
    public void init() {
        log.info("Starting replication lag monitor: maxReplicationDelayMillis={}ms (primary, probe-based, "
                        + "RPS-invariant)",
                taskConfig.getMaxReplicationDelayMillis());
        sinkEventsPublisher.fireReplicationLagMonitorStartedEvent();
    }


    @Override
    public void cleanup() {
        log.info("Stopping replication lag monitor");
        activeLagTrackers.clear();
        sinkEventsPublisher.fireReplicationLagMonitorStoppedEvent();
    }

    @Override
    public int poll(final JobContext<Void> context, final JobResponseCombiner<Void> responseCombiner) {
        try {
            final AllIndicesCheckpoints sourceCheckpoints = sourceEsClient.getAllIndicesCheckpoints();
            if (sourceCheckpoints == null || sourceCheckpoints.getCheckpointsMetadata() == null) {
                reportUnavailableCheckpoints("source");
                return 0;
            }

            final AllIndicesCheckpoints sinkCheckpoints = sinkEsClient.getAllIndicesCheckpoints();
            if (sinkCheckpoints == null || sinkCheckpoints.getCheckpointsMetadata() == null) {
                reportUnavailableCheckpoints("sink");
                return 0;
            }

            final Map<String, Map<Integer, Long>> sourceLocalCheckpoints = toLocalCheckpointMap(sourceCheckpoints);

            final Set<String> seenShardKeys = new HashSet<>();
            for (final IndexCheckpoints indexCheckpoints : sinkCheckpoints.getCheckpointsMetadata()) {
                if (isReplicationIndex(indexCheckpoints.getIndexName())) {
                    reportIndexLag(indexCheckpoints, sourceLocalCheckpoints, seenShardKeys);
                }
            }
            activeLagTrackers.keySet().retainAll(seenShardKeys);
            return 0;
        } catch (final Exception e) {
            log.error("Failed to compute replication lag report - {}", e.getMessage(), e);
            sinkEventsPublisher.fireReplicationLagMonitorFailedEvent(e.getMessage());
            return 0;
        }
    }

    private void reportUnavailableCheckpoints(final String cluster) {
        final String message = String.format("%s checkpoints unavailable; skipping replication lag computation", cluster);
        log.error(message);
        sinkEventsPublisher.fireReplicationLagMonitorFailedEvent(message);
    }

    private void reportIndexLag(final IndexCheckpoints sinkIndexCheckpoints,
                                final Map<String, Map<Integer, Long>> sourceLocalCheckpoints,
                                final Set<String> seenShardKeys) {
        final String indexName = sinkIndexCheckpoints.getIndexName();
        final List<ShardCheckpoint> sinkShards = sinkIndexCheckpoints.getShardsCheckpointMetadata() == null
                ? Collections.emptyList()
                : sinkIndexCheckpoints.getShardsCheckpointMetadata();
        final Map<Integer, Long> sourceShards =
                sourceLocalCheckpoints.getOrDefault(indexName, Collections.emptyMap());

        final long thresholdMillis = taskConfig.getMaxReplicationDelayMillis();
        final long nowMillis = currentTimeMillis();

        int delayedShardCount = 0;
        long maxObservedDelayMillis = 0;

        for (final ShardCheckpoint sinkShard : sinkShards) {
            final Long sourceLocalCheckpoint = sourceShards.get(sinkShard.getShardId());
            if (sourceLocalCheckpoint == null) {
                continue;
            }
            final String shardKey = indexName + ':' + sinkShard.getShardId();
            seenShardKeys.add(shardKey);

            final long sinkLocalCheckpoint = sinkShard.getLocalCheckpoint();

            final long delayMillis = advanceLagTracker(shardKey, sourceLocalCheckpoint, sinkLocalCheckpoint, nowMillis);
            final boolean delayBreached = delayMillis > thresholdMillis;

            if (delayBreached) {
                delayedShardCount++;
                maxObservedDelayMillis = Math.max(maxObservedDelayMillis, delayMillis);
            }
        }

        if (delayedShardCount == 0) {
            return;
        }

        log.warn("Replication lag detected for index={}: laggingShards={}/{} "
                        + "maxDelay={}ms (threshold={}ms)",
                indexName, delayedShardCount, sinkShards.size(),
                maxObservedDelayMillis, thresholdMillis);

        sinkEventsPublisher.fireReplicationLagReportEvent(ReplicationLagReportEvent.builder()
                .indexName(indexName)
                .delayedShardCount(delayedShardCount)
                .maxReplicationDelayMillis(maxObservedDelayMillis)
                .build());
    }


    private long advanceLagTracker(final String shardKey, final long sourceLocalCheckpoint,
                                   final long sinkLocalCheckpoint, final long nowMillis) {
        ShardLagTracker tracker = activeLagTrackers.get(shardKey);

        if (tracker != null && sinkLocalCheckpoint >= tracker.getTargetSeqNo()) {
            activeLagTrackers.remove(shardKey);
            tracker = null;
        }

        if (tracker == null) {
            if (sourceLocalCheckpoint > sinkLocalCheckpoint) {
                activeLagTrackers.put(shardKey, new ShardLagTracker(sourceLocalCheckpoint, nowMillis));
            }
            return 0L;
        }

        return Math.max(0L, nowMillis - tracker.getStartedAtMillis());
    }

    long currentTimeMillis() {
        return System.currentTimeMillis();
    }

    private boolean isReplicationIndex(final String indexName) {
        final List<String> excludePatterns = taskConfig.getExcludePatterns();
        if (excludePatterns != null && excludePatterns.stream().anyMatch(indexName::matches)) {
            return false;
        }
        final List<String> patterns = taskConfig.getPattern();
        if (patterns == null || patterns.isEmpty()) {
            return false;
        }
        return patterns.stream().anyMatch(indexName::matches);
    }

    private Map<String, Map<Integer, Long>> toLocalCheckpointMap(final AllIndicesCheckpoints checkpoints) {
        if (checkpoints == null || checkpoints.getCheckpointsMetadata() == null) {
            return Collections.emptyMap();
        }
        return checkpoints.getCheckpointsMetadata().stream()
                .filter(index -> index.getShardsCheckpointMetadata() != null)
                .collect(Collectors.toMap(
                        IndexCheckpoints::getIndexName,
                        index -> index.getShardsCheckpointMetadata().stream()
                                .collect(Collectors.toMap(
                                        ShardCheckpoint::getShardId,
                                        ShardCheckpoint::getLocalCheckpoint,
                                        (a, b) -> b)),
                        (a, b) -> b));
    }
}
