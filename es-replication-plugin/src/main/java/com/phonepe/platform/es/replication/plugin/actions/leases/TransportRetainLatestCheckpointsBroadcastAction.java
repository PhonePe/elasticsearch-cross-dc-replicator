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

package com.phonepe.platform.es.replication.plugin.actions.leases;

import static com.phonepe.platform.es.replication.plugin.ReplicationPlugin.LEASE_ACQUIRER_THREADPOOL_NAME;

import com.phonepe.platform.es.replication.plugin.leases.RetentionLeaseUtil;
import com.phonepe.platform.es.replicator.models.leases.ShardLeaseApplyResult;
import java.util.concurrent.Executor;
import lombok.val;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.ActionFilters;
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
import org.elasticsearch.index.seqno.RetentionLeaseActions;
import org.elasticsearch.index.seqno.RetentionLeaseAlreadyExistsException;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.transport.TransportResponseHandler;
import org.elasticsearch.transport.TransportService;

import java.io.IOException;
import java.util.stream.Collectors;

public class TransportRetainLatestCheckpointsBroadcastAction extends TransportBroadcastByNodeAction<RetainLatestCheckpointsRequest, RetainLatestCheckpointsResponse, ShardLeaseApplyResult> {
    private static final String LEASE_ACQUIRER_SOURCE = "es-replicator";
    private static final Logger log = LogManager.getLogger(TransportRetainLatestCheckpointsBroadcastAction.class);

    private final IndicesService indicesService;
    private final TransportService transportService;
    private final ThreadPool threadpool;

    @Inject
    public TransportRetainLatestCheckpointsBroadcastAction(final ClusterService clusterService,
                                                           final TransportService transportService,
                                                           final IndicesService indicesService,
                                                           final ActionFilters actionFilters,
                                                           final IndexNameExpressionResolver indexNameExpressionResolver,
                                                           final ThreadPool threadPool) {
        super(RetainLatestCheckpointsAction.ACTION_NAME, clusterService, transportService, actionFilters, indexNameExpressionResolver,
                RetainLatestCheckpointsRequest::new,  threadPool.executor(LEASE_ACQUIRER_THREADPOOL_NAME));
        this.threadpool = threadPool;
        this.indicesService = indicesService;
        this.transportService = transportService;
    }


    @Override
    protected ShardLeaseApplyResult readShardResult(final StreamInput in) throws IOException {
        return new ShardLeaseApplyResult(in);
    }

    @Override
    protected ResponseFactory<RetainLatestCheckpointsResponse, ShardLeaseApplyResult> getResponseFactory(RetainLatestCheckpointsRequest request,
                                                                                                         ClusterState clusterState) {
        return (totalShards, successfulShards, failedShards, shardLeaseApplyResults, shardFailures) -> RetainLatestCheckpointsResponse.builder()
                .totalShards(totalShards)
                .successfulShards(successfulShards)
                .failedShards(failedShards)
                .shardFailures(shardFailures)
                .leaseApplyResults(shardLeaseApplyResults)
                .build();
    }


    @Override
    protected RetainLatestCheckpointsRequest readRequestFrom(final StreamInput in) throws IOException {
        return new RetainLatestCheckpointsRequest(in);
    }

    @Override
    protected void shardOperation(final RetainLatestCheckpointsRequest request,
                                  final ShardRouting shardRouting,
                                  final Task task,
                                  final ActionListener<ShardLeaseApplyResult> actionListener) {


        try {
            val retentionLeaseId = RetentionLeaseUtil.retentionLeaseIdForShard(request.getClusterId(), "esr", shardRouting.shardId());
            val indexService = indicesService.indexServiceSafe(shardRouting.index());
            val indexShard = indexService.getShard(shardRouting.id());
            val checkpointToRetain =  indexShard.getLastSyncedGlobalCheckpoint();
            log.info("Shard: {} - LocalCheckpoint: {}, GlobalCheckpoint: {}, MaxSeqNo: {}",
                    shardRouting.shardId(),
                    indexShard.getLocalCheckpoint(),
                    indexShard.getLastSyncedGlobalCheckpoint(), indexShard.getMaxSeqNoOfUpdatesOrDeletes());
            log.info("Checkpoint to retain for shard: {} - {}", shardRouting.shardId(), checkpointToRetain);

            final RetentionLeaseActions.AddRequest addRequest = new RetentionLeaseActions.AddRequest(
                    shardRouting.shardId(),
                    retentionLeaseId,
                    checkpointToRetain,
                    LEASE_ACQUIRER_SOURCE
            );

            addOrRenewLease(shardRouting, actionListener, addRequest, checkpointToRetain, retentionLeaseId);
        } catch (Exception e) {
            log.error("Error retaining checkpoint for shard: {}", shardRouting.shardId());
            actionListener.onFailure(e);
        }
    }

    private void addOrRenewLease(ShardRouting shardRouting, ActionListener<ShardLeaseApplyResult> actionListener, RetentionLeaseActions.AddRequest addRequest, long checkpointToRetain, String retentionLeaseId) {
        transportService.sendRequest(transportService.getLocalNode(), RetentionLeaseActions.ADD.name(),
                addRequest, new TransportResponseHandler<ActionResponse.Empty>() {

                    @Override
                    public Executor executor() {
                        return threadpool.executor(LEASE_ACQUIRER_THREADPOOL_NAME);
                    }

                    @Override
                    public void handleResponse(ActionResponse.Empty response) {
                        actionListener.onResponse(toSuccessfulLeaseApplyResult(shardRouting, checkpointToRetain));
                    }

                    @Override
                    public void handleException(TransportException exp) {
                        log.error("Retention lease add lease failed for shard: {}, leaseId: {}, seq: {}.. renewing",
                                shardRouting.shardId(), retentionLeaseId, checkpointToRetain, exp);

                        if (exp.unwrapCause() instanceof RetentionLeaseAlreadyExistsException) {
                            log.info("Retention lease already exists for shard: {}, leaseId: {}, seq: {}.. renewing",
                                    shardRouting.shardId(), retentionLeaseId, checkpointToRetain);
                            renewLease(shardRouting, retentionLeaseId, checkpointToRetain, actionListener);
                        } else {
                            actionListener.onResponse(toFailedLeaseApplyResult(shardRouting, checkpointToRetain, exp));
                        }
                    }

                    @Override
                    public ActionResponse.Empty read(StreamInput in) {
                        return ActionResponse.Empty.INSTANCE;
                    }
                });
    }

    private void renewLease(final ShardRouting shardRouting,
                            final String retentionLeaseId,
                            final long checkpointToRetain,
                            final ActionListener<ShardLeaseApplyResult> actionListener) {
        final RetentionLeaseActions.RenewRequest renewRequest = new RetentionLeaseActions.RenewRequest(
                shardRouting.shardId(),
                retentionLeaseId,
                checkpointToRetain,
                LEASE_ACQUIRER_SOURCE
        );

        transportService.sendRequest(transportService.getLocalNode(), RetentionLeaseActions.RENEW.name(),
                renewRequest, new TransportResponseHandler<>() {
                    @Override
                    public Executor executor() {
                        return threadpool.executor(LEASE_ACQUIRER_THREADPOOL_NAME);
                    }

                    @Override
                    public void handleResponse(TransportResponse response) {
                        log.info("Retention lease renew successful for shard: {}, leaseId: {}, seq: {}.. renewing",
                                shardRouting.shardId(), retentionLeaseId, checkpointToRetain);
                        actionListener.onResponse(toSuccessfulLeaseApplyResult(shardRouting, checkpointToRetain));
                    }

                    @Override
                    public void handleException(TransportException exp) {
                        log.error("Retention lease renew failed for shard: {}, leaseId: {}, seq: {}.. renewing",
                                shardRouting.shardId(), retentionLeaseId, checkpointToRetain, exp);
                        actionListener.onResponse(toFailedLeaseApplyResult(shardRouting, checkpointToRetain, exp));
                    }

                    @Override
                    public TransportResponse read(StreamInput in) {
                        return ActionResponse.Empty.INSTANCE;
                    }
                });
    }

    @Override
    protected ShardsIterator shards(final ClusterState clusterState, final RetainLatestCheckpointsRequest request, final String[] concreteIndices) {
        return new PlainShardsIterator(clusterState.routingTable().allShards(concreteIndices)
                .getShardRoutings().stream().filter(ShardRouting::primary)
                .collect(Collectors.toList()));
    }

    @Override
    protected ClusterBlockException checkGlobalBlock(final ClusterState state, final RetainLatestCheckpointsRequest request) {
        return null;
    }

    @Override
    protected ClusterBlockException checkRequestBlock(final ClusterState state, final RetainLatestCheckpointsRequest request, final String[] concreteIndices) {
        return null;
    }

    private static ShardLeaseApplyResult toLeaseApplyResult(final ShardRouting shardRouting,
                                                            final long checkpointToRetain,
                                                            final TransportException exp,
                                                            final boolean success) {
        return ShardLeaseApplyResult.builder()
                .shardId(shardRouting.id())
                .retainedSequenceNumber(checkpointToRetain)
                .success(success)
                .failureReason(exp != null
                        ? exp.getDetailedMessage()
                        : null)
                .indexName(shardRouting.getIndexName()).build();
    }

    private static ShardLeaseApplyResult toSuccessfulLeaseApplyResult(final ShardRouting shardRouting,
                                                                      final long checkpointToRetain) {
        return toLeaseApplyResult(shardRouting, checkpointToRetain, null, true);
    }

    private static ShardLeaseApplyResult toFailedLeaseApplyResult(final ShardRouting shardRouting,
                                                                  final long checkpointToRetain,
                                                                  final TransportException exp) {
        return toLeaseApplyResult(shardRouting, checkpointToRetain, exp, false);
    }
}
