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

import com.google.inject.Inject;
import com.google.inject.assistedinject.Assisted;
import com.phonepe.plaftorm.es.replicator.commons.job.Job;
import com.phonepe.plaftorm.es.replicator.commons.job.JobContext;
import com.phonepe.plaftorm.es.replicator.commons.job.JobResponseCombiner;
import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import com.phonepe.platform.es.connector.source.factories.ShardReplicationTaskFactory;
import com.phonepe.platform.es.connector.source.managers.TasksManager;
import com.phonepe.platform.es.connector.source.models.IndexReplicateRequest;
import com.phonepe.platform.es.connector.source.models.ShardReplicateRequest;
import com.phonepe.platform.es.replicator.models.EsShardRouting;
import com.phonepe.platform.es.replicator.models.ShardId;
import java.util.List;
import java.util.stream.Collectors;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.cluster.routing.ShardRoutingState;


@Slf4j
public class IndexReplicationTask implements Job<Void> {
    private final IndexReplicateRequest indexReplicateRequest;
    private final TasksManager tasksManager;

    private final ShardReplicationTaskFactory shardReplicationTaskFactory;
    private final SourceEventsPublisher sourceEventsPublisher;

    @Inject
    @Builder
    public IndexReplicationTask(@Assisted final IndexReplicateRequest indexReplicateRequest,
                                final TasksManager tasksManager,
                                final ShardReplicationTaskFactory shardReplicationTaskFactory,
                                final SourceEventsPublisher sourceEventsPublisher) {

        this.indexReplicateRequest = indexReplicateRequest;
        this.tasksManager = tasksManager;
        this.shardReplicationTaskFactory = shardReplicationTaskFactory;
        this.sourceEventsPublisher = sourceEventsPublisher;
    }

    @Override
    public String jobId() {
        return indexReplicateRequest.getIndexMetadata().getIndexName();
    }

    @Override
    public void cancel() {
        // This job is not a polling job, it is scheduled and executed by AutoFollowTask
    }

    @Override
    public Void execute(final JobContext<Void> context, final JobResponseCombiner<Void> responseCombiner) {
        /*

        case1: no task present for a shard in running state -> start new tasks starting from any translog checkpoints if present
        case2: if task present, then
            2.1: if shard is running and task is also in running state -> NOOP
            2.1: if shard goes to not running and task state is running -> cancel and de-register the shard polling task

         */

        launchJobsForNewShards();
        cancelInvalidTasks();

        return null;
    }

    private void launchJobsForNewShards() {

        List<EsShardRouting> newShards = indexReplicateRequest.getIndexMetadata().getShardRoutings().stream()
                .filter(routing -> routing.getState().equals(ShardRoutingState.STARTED.name()))
                .filter(EsShardRouting::isPrimary)
                .filter(this::isOwnedByThisWorker)
                .filter(routing -> !tasksManager.isTaskRunning(ShardReplicateRequest.fromShardRouting(routing)))
                .collect(Collectors.toList());

        if (newShards.isEmpty()) {
            log.debug("No new shards found for replication");
            return;
        }

        log.info("{} shards are not running", newShards);

        List<Job<Void>> jobs = newShards.stream()
                .map(esShardRouting -> shardReplicationTaskFactory.create(ShardReplicateRequest.builder()
                                .indexMetadata(indexReplicateRequest.getIndexMetadata())
                                .currentNodeId(indexReplicateRequest.getCurrentNodeId())
                                .shardRouting(esShardRouting)
                                .build()))
                .collect(Collectors.toList());
        tasksManager.schedule(jobs);
    }

    private void cancelInvalidTasks() {
        stopNonRunningShardsOnCurrentNode();
        removeTasksForShardsThatMovedToAnotherNode();
    }

    private void stopNonRunningShardsOnCurrentNode() {
        // look for shards that are not in started state but we have a task running
        List<EsShardRouting> nonStartedShards = indexReplicateRequest.getIndexMetadata().getShardRoutings().stream()
                .filter(EsShardRouting::isPrimary)
                .filter(routing -> !routing.getState().equals(ShardRoutingState.STARTED.name()))
                .filter(this::isOwnedByThisWorker)
                .filter(routing -> tasksManager.isTaskRunning(ShardReplicateRequest.fromShardRouting(routing)))
                .collect(Collectors.toList());

        if (!nonStartedShards.isEmpty()) {
            nonStartedShards.forEach(routing -> {
                String shardId = ShardReplicateRequest.fromShardRouting(routing);
                tasksManager.cancel(shardId);
                sourceEventsPublisher.fireStopNonRunningShardOnCurrentNode(
                        ShardReplicateRequest.fromShardRouting(routing), indexReplicateRequest.getCurrentNodeId());
            });
        }
    }

    private void removeTasksForShardsThatMovedToAnotherNode() {
        // remove shards that are no longer owned by this worker but we have a task running
        List<EsShardRouting> shardsMovedToOtherNodes = indexReplicateRequest.getIndexMetadata().getShardRoutings().stream()
                .filter(EsShardRouting::isPrimary)
                .filter(routing -> !isOwnedByThisWorker(routing))
                .filter(routing -> tasksManager.isTaskRunning(ShardReplicateRequest.fromShardRouting(routing)))
                .collect(Collectors.toList());

        shardsMovedToOtherNodes.forEach(routing -> {
            String shardId = ShardReplicateRequest.fromShardRouting(routing);
            tasksManager.cancel(shardId);
            sourceEventsPublisher.fireStopShardMovedToAnotherNode(ShardReplicateRequest.fromShardRouting(routing),
                    indexReplicateRequest.getCurrentNodeId());
        });
    }

    private boolean isOwnedByThisWorker(final EsShardRouting routing) {
        ShardId shardId = ShardId.of(routing.getIndexName(), routing.getShardId());
        return indexReplicateRequest.getAssignedShardIds().contains(shardId);
    }
}
