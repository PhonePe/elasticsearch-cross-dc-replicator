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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.codahale.metrics.MetricRegistry;
import com.phonepe.plaftorm.es.replicator.commons.job.JobContext;
import com.phonepe.plaftorm.es.replicator.commons.job.JobResponseCombiner;
import com.phonepe.plaftorm.es.replicator.commons.strategy.FixedTimeWaitPollConfig;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.source.config.AutoFollowTaskConfig;
import com.phonepe.platform.es.connector.source.config.IndexReplicationPattern;
import com.phonepe.platform.es.connector.source.controlplane.IndexResourceRegistry;
import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import com.phonepe.platform.es.connector.source.factories.IndexReplicationTaskFactory;
import com.phonepe.platform.es.connector.source.managers.SourceReplicationManager;
import com.phonepe.platform.es.connector.source.managers.TasksManager;
import com.phonepe.platform.es.connector.source.models.IndexReplicateRequest;
import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import com.phonepe.platform.es.replicator.models.GetIndexAndShardsMetadataResponse;
import com.phonepe.platform.es.replicator.models.ShardId;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import java.util.List;
import java.util.Set;
import org.elasticsearch.cluster.metadata.IndexMetadata.State;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class AutoFollowTaskTest {

    private static final String WORKER_ID = "test-worker";

    @Mock private ESClient esClient;
    @Mock private IndexReplicationTaskFactory indexReplicationTaskFactory;
    @Mock private IndexResourceRegistry indexResourceRegistry;
    @Mock private TasksManager tasksManager;
    @Mock private SourceReplicationManager sourceReplicationManager;
    @Mock private SourceEventsPublisher sourceEventsPublisher;
    @Mock private JobContext<Void> jobContext;
    @Mock private JobResponseCombiner<Void> jobResponseCombiner;

    private AutoFollowTask autoFollowTask;

    @BeforeEach
    void setUp() {
        MetricRegistry metricRegistry = new MetricRegistry();
        ReplicatorClusterInfo clusterInfo = ReplicatorClusterInfo.builder()
                .name("test-cluster")
                .clusterId("test-cluster")
                .role(ReplicatorClusterInfo.Role.SOURCE_CONNECTOR)
                .instanceId("test-instance")
                .build();
        AutoFollowTaskConfig autoFollowTaskConfig = AutoFollowTaskConfig.builder()
                .pollConfig(FixedTimeWaitPollConfig.builder()
                        .minSleepTimeInMs(1000).jitterInMs(100).build())
                .build();
        IndexReplicationPattern indexReplicationPattern = IndexReplicationPattern.builder()
                .pattern(List.of(".*")).excludePatterns(List.of("$^")).build();
        autoFollowTask = new AutoFollowTask(
                esClient,
                indexReplicationTaskFactory,
                autoFollowTaskConfig,
                tasksManager,
                sourceReplicationManager,
                metricRegistry,
                indexReplicationPattern,
                clusterInfo,
                sourceEventsPublisher,
                indexResourceRegistry,
                WORKER_ID);
        when(jobContext.getJobId()).thenReturn("AutoFollowTask");
    }

    @Test
    void poll_shouldScheduleTasksForAssignedIndices() throws Exception {
        EsIndexMetadata indexMetadata1 = EsIndexMetadata.builder()
                .indexName("test1").state(State.OPEN.name()).build();
        EsIndexMetadata indexMetadata2 = EsIndexMetadata.builder()
                .indexName("test2").state(State.OPEN.name()).build();
        EsIndexMetadata indexMetadata3 = EsIndexMetadata.builder()
                .indexName("test3").state(State.OPEN.name()).build();

        GetIndexAndShardsMetadataResponse response = GetIndexAndShardsMetadataResponse.builder()
                .indexMetadatas(List.of(indexMetadata1, indexMetadata2, indexMetadata3))
                .currentNodeId(WORKER_ID)
                .build();
        when(esClient.getIndexAndShardsMetadata(any())).thenReturn(response);

        when(indexResourceRegistry.getAssignedShardIds()).thenReturn(
                Set.of(ShardId.of("test1", 0), ShardId.of("test2", 0)));
        when(tasksManager.isTaskRunning(any())).thenReturn(false);

        autoFollowTask.poll(jobContext, jobResponseCombiner);

        ArgumentCaptor<IndexReplicateRequest> captor = ArgumentCaptor.forClass(IndexReplicateRequest.class);
        verify(indexReplicationTaskFactory, times(3)).create(captor.capture());

        List<IndexReplicateRequest> requests = captor.getAllValues();
        assertEquals(3, requests.size());

        IndexReplicateRequest req1 = requests.stream()
                .filter(r -> r.getIndexMetadata().getIndexName().equals("test1")).findFirst().orElseThrow();
        assertEquals(WORKER_ID, req1.getCurrentNodeId());
        assertTrue(req1.getAssignedShardIds().contains(ShardId.of("test1", 0)));

        IndexReplicateRequest req2 = requests.stream()
                .filter(r -> r.getIndexMetadata().getIndexName().equals("test2")).findFirst().orElseThrow();
        assertEquals(WORKER_ID, req2.getCurrentNodeId());
        assertTrue(req2.getAssignedShardIds().contains(ShardId.of("test2", 0)));

        IndexReplicateRequest req3 = requests.stream()
                .filter(r -> r.getIndexMetadata().getIndexName().equals("test3")).findFirst().orElseThrow();
        assertEquals(WORKER_ID, req3.getCurrentNodeId());
        assertTrue(req3.getAssignedShardIds().isEmpty());
    }

    @Test
    void poll_noAssignments_schedulesNoTasks() throws Exception {
        GetIndexAndShardsMetadataResponse response = GetIndexAndShardsMetadataResponse.builder()
                .indexMetadatas(List.of(EsIndexMetadata.builder()
                        .indexName("test1").state(State.OPEN.name()).build()))
                .currentNodeId(WORKER_ID)
                .build();
        when(esClient.getIndexAndShardsMetadata(any())).thenReturn(response);
        when(indexResourceRegistry.getAssignedShardIds()).thenReturn(Set.of());

        autoFollowTask.poll(jobContext, jobResponseCombiner);

        verify(indexReplicationTaskFactory, never()).create(any());
    }

    @Test
    void poll_taskAlreadyRunning_doesNotScheduleAgain() throws Exception {
        EsIndexMetadata indexMetadata = EsIndexMetadata.builder()
                .indexName("test1").state(State.OPEN.name()).build();
        GetIndexAndShardsMetadataResponse response = GetIndexAndShardsMetadataResponse.builder()
                .indexMetadatas(List.of(indexMetadata))
                .currentNodeId(WORKER_ID)
                .build();
        when(esClient.getIndexAndShardsMetadata(any())).thenReturn(response);
        when(indexResourceRegistry.getAssignedShardIds()).thenReturn(Set.of(ShardId.of("test1", 0)));
        when(tasksManager.isTaskRunning("test1")).thenReturn(true);

        autoFollowTask.poll(jobContext, jobResponseCombiner);

        verify(indexReplicationTaskFactory, never()).create(any());
    }
}