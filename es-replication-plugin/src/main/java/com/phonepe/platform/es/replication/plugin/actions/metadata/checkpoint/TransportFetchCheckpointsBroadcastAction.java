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

package com.phonepe.platform.es.replication.plugin.actions.metadata.checkpoint;

import com.phonepe.platform.es.replication.plugin.ReplicationPlugin;
import com.phonepe.platform.es.replicator.models.checkpoint.IndexCheckpoints;
import com.phonepe.platform.es.replicator.models.checkpoint.ShardCheckpoint;
import lombok.extern.slf4j.Slf4j;
import lombok.val;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.DefaultShardOperationFailedException;
import org.elasticsearch.action.support.broadcast.node.TransportBroadcastByNodeAction;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.routing.PlainShardsIterator;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardsIterator;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.inject.Inject;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportService;

import java.io.IOException;
import java.util.List;
import java.util.stream.Collectors;

@Slf4j
public class TransportFetchCheckpointsBroadcastAction extends TransportBroadcastByNodeAction<FetchCheckpointsRequest, FetchCheckpointsResponse, ShardCheckpoint> {
    private final IndicesService indicesService;

    @Inject
    public TransportFetchCheckpointsBroadcastAction(ClusterService clusterService, TransportService transportService,
                                          IndicesService indicesService, ActionFilters actionFilters,
                                          IndexNameExpressionResolver indexNameExpressionResolver) {
        super(FetchCheckpointsAction.ACTION_NAME, clusterService, transportService, actionFilters, indexNameExpressionResolver,
                FetchCheckpointsRequest::new,  ReplicationPlugin.REPLICATOR_THREADPOOL_NAME);
        this.indicesService = indicesService;
    }





    @Override
    protected ShardCheckpoint readShardResult(final StreamInput in) throws IOException {
        return new ShardCheckpoint(in);
    }

    @Override
    protected FetchCheckpointsResponse newResponse(final FetchCheckpointsRequest request,
                                                   final int totalShards,
                                                   final int successfulShards,
                                                   final int failedShards,
                                                   final List<ShardCheckpoint> shardCheckpoints,
                                                   final List<DefaultShardOperationFailedException> shardFailures,
                                                   final ClusterState clusterState) {

       val groups = shardCheckpoints.stream().collect(Collectors.groupingBy(ShardCheckpoint::getIndexName))
               .entrySet()
               .stream()
               .map(entry -> IndexCheckpoints.builder()
                       .indexName(entry.getKey())
                       .shardsCheckpointMetadata(entry.getValue())
                       .build())
               .collect(Collectors.toList());

        return FetchCheckpointsResponse.builder()
                .checkpointsMetadata(groups)
                .build();
    }

    @Override
    protected FetchCheckpointsRequest readRequestFrom(final StreamInput in) throws IOException {
        return new FetchCheckpointsRequest(in);
    }

    @Override
    protected void shardOperation(final FetchCheckpointsRequest request, final ShardRouting shardRouting, final Task task, final ActionListener<ShardCheckpoint> actionListener) {
        try {
            ShardCheckpoint checkpoint = shardOperation(shardRouting);
            actionListener.onResponse(checkpoint);
        } catch (Exception e) {
            log.error("Error fetching checkpoint for shard: {}", shardRouting.shardId());
            actionListener.onFailure(e);
        }
    }

    protected ShardCheckpoint shardOperation(final ShardRouting shardRouting) {
        IndexService indexService = indicesService.indexServiceSafe(shardRouting.index());
        IndexShard indexShard = indexService.getShard(shardRouting.id());

        return  ShardCheckpoint.builder()
                .indexName(shardRouting.index().getName())
                .indexUUID(shardRouting.index().getUUID())
                .shardId(indexShard.shardId().getId())
                .lastSyncedGlobalCheckpoint(indexShard.getLastSyncedGlobalCheckpoint())
                .localCheckpoint(indexShard.getLocalCheckpoint())
                .maxSeqNoOfUpdatesOrDeletes(indexShard.getMaxSeqNoOfUpdatesOrDeletes())
                .operationPrimaryTerm(indexShard.getOperationPrimaryTerm())
                .minRetainedSeqNo(indexShard.getMinRetainedSeqNo())
                .build();
    }

    @Override
    protected ShardsIterator shards(final ClusterState clusterState, final FetchCheckpointsRequest request, final String[] concreteIndices) {
        return new PlainShardsIterator(clusterState.routingTable().allShards(concreteIndices)
                .getShardRoutings().stream().filter(ShardRouting::primary)
                .collect(Collectors.toList()));
    }

    @Override
    protected ClusterBlockException checkGlobalBlock(final ClusterState state, final FetchCheckpointsRequest request) {
        return null;
    }

    @Override
    protected ClusterBlockException checkRequestBlock(final ClusterState state, final FetchCheckpointsRequest request, final String[] concreteIndices) {
        return null;
    }
}
