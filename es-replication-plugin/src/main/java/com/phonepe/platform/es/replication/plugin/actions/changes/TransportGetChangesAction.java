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

package com.phonepe.platform.es.replication.plugin.actions.changes;

import static com.phonepe.platform.es.replication.plugin.ReplicationPlugin.GET_CHANGE_THREADPOOL_NAME;

import com.phonepe.platform.es.replication.plugin.metrics.MetricsHandler;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.single.shard.TransportSingleShardAction;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.ShardsIterator;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.inject.Inject;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.index.translog.Translog.Snapshot;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportActionProxy;
import org.elasticsearch.transport.TransportService;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

public class TransportGetChangesAction extends TransportSingleShardAction<GetChangesRequest, GetChangesResponse> {
    private static final Logger log = LogManager.getLogger(TransportGetChangesAction.class);
    private final IndicesService indicesService;
    private final MetricsHandler metricsHandler;

    @Inject
    public TransportGetChangesAction(ThreadPool threadPool,
                                     ClusterService clusterService,
                                     TransportService transportService,
                                     ActionFilters actionFilters,
                                     IndexNameExpressionResolver indexNameExpressionResolver,
                                     IndicesService indicesService,
                                     MetricsHandler metricsHandler) {
        super(GetChangesAction.ACTION_NAME, threadPool, clusterService, transportService, actionFilters, indexNameExpressionResolver,
                GetChangesRequest::new, threadPool.executor(GET_CHANGE_THREADPOOL_NAME));
        this.indicesService = indicesService;
        this.metricsHandler = metricsHandler;
        TransportActionProxy.registerProxyAction(transportService, GetChangesAction.ACTION_NAME, false, GetChangesResponse::new);
    }

    @Override
    protected GetChangesResponse shardOperation(GetChangesRequest request, ShardId shardId) {
        throw new UnsupportedOperationException();
    }

    @Override
    protected void asyncShardOperation(GetChangesRequest request, ShardId shardId, ActionListener<GetChangesResponse> listener) {
        // Fork the execution to the appropriate thread pool

        getExecutor(request, shardId).execute(() -> {
            try {
                long startTime = System.currentTimeMillis();
                IndexShard indexShard = indicesService.indexServiceSafe(shardId.getIndex()).getShard(shardId.getId());

                long lastSyncedGlobalCheckpoint = indexShard.getLastSyncedGlobalCheckpoint();

                if (lastSyncedGlobalCheckpoint < request.getFromSeqNo()) {
                    log.debug("Last synced global checkpoint: {}, RequstedFromSeqNo: {}", indexShard.getLastSyncedGlobalCheckpoint(), request.getFromSeqNo());
                    listener.onResponse(new GetChangesResponse(
                            Collections.emptyList(),
                            request.getFromSeqNo(),
                            indexShard.getMaxSeqNoOfUpdatesOrDeletes(),
                            indexShard.getLastSyncedGlobalCheckpoint(),
                            List.of()));
                    return;
                }

                long toSeq = Math.min(lastSyncedGlobalCheckpoint, request.getToSeqNo());

                if (log.isDebugEnabled()) {
                    log.debug("Requested changes from {}->{}, global checkpoint is at: {}. Final selection range is {}->{}",
                            request.getFromSeqNo(), request.getToSeqNo(), lastSyncedGlobalCheckpoint,
                            request.getFromSeqNo(), toSeq);
                }

                List<Translog.Operation> operations = getHistoryOfOperationsWithSizeLimit(
                        indexShard,
                        request.getFromSeqNo(),
                        toSeq,
                        request.getMaxBatchSizeInBytes(),
                        request.getMaxDocumentSizeInBatch());

                List<String> docIds = toDocIds(operations);

                log.debug("Found {} operations for shard: {}, fromSeq: {}", operations.size(), shardId, request.getFromSeqNo());
                listener.onResponse(new GetChangesResponse(
                        operations,
                        request.getFromSeqNo(),
                        indexShard.getMaxSeqNoOfUpdatesOrDeletes(),
                        indexShard.getLastSyncedGlobalCheckpoint(),
                        docIds));
                long endTime = System.currentTimeMillis();

                metricsHandler.recordGetChangesActionMetrics(startTime, endTime);
            } catch (Exception e) {
                log.error("Error fetching changes for shard: {}, fromSeq: {}, toSeq: {}", shardId, request.getFromSeqNo(), request.getToSeqNo(), e);
                metricsHandler.recordGetChangesActionFailureMetrics();
                listener.onFailure(e);
            }
        });
    }

    private static List<String> toDocIds(List<Translog.Operation> operations) {
        return operations.stream()
                .map(op -> {
                    switch (op.opType()) {
                        case CREATE:
                        case INDEX:
                            return Translog.Operation.Type.INDEX.name() + "_" + ((Translog.Index) op).id();
                        case DELETE:
                            return Translog.Operation.Type.DELETE.name() + "_" + ((Translog.Delete) op).id();
                        case NO_OP:
                            return Translog.Operation.Type.NO_OP.name() + "_" + ((Translog.NoOp) op).reason();
                        default:
                            return null;
                    }
                }).collect(Collectors.toList());
    }

    @Override
    protected Writeable.Reader<GetChangesResponse> getResponseReader() {
        return GetChangesResponse::new;
    }

    @Override
    protected boolean resolveIndex(GetChangesRequest request) {
        return true;
    }

    @Override
    protected ShardsIterator shards(ClusterState state, TransportSingleShardAction<GetChangesRequest, GetChangesResponse>.InternalRequest request) {
        IndexShardRoutingTable table =  state.routingTable().shardRoutingTable(request.request().getShardId());
        log.debug("Shard routing table selected {}", table.activeShards());
        return table.activeInitializingShardsRandomIt();
    }

    // Contract has changed between 7.x and 8.x, in 8.x ES doesn't provide separate source(index and translog) to get changeSnapshot.
    public List<Translog.Operation> getHistoryOfOperationsWithSizeLimit(IndexShard indexShard, long startSeqNo, long toSeqNo,
                                                           long maxBatchSizeInBytes, long maxDocumentSizeInBatch) throws IOException {
        List<Translog.Operation> operations = new ArrayList<>();
        try(Snapshot snapshot = indexShard.newChangesSnapshot("esr", startSeqNo, toSeqNo, false,false, false)) {
            long currentBatchSize = 0;
            Translog.Operation op;

            while ((op = snapshot.next()) != null) {
                long operationSize = op.estimateSize();

                if (operationSize > maxDocumentSizeInBatch) {
                    if (!operations.isEmpty()) {
                        break;
                    } else {
                        // Add the large translog in a batch of its own.
                        // This will fail in fragmentation but ensures rest of the operations are not affected.
                        operations.add(op);
                        break;
                    }
                } else if (currentBatchSize + operationSize > maxBatchSizeInBytes) {
                    break;
                } else {
                    operations.add(op);
                    currentBatchSize += operationSize;
                }
            }
            log.debug("Collected {} operations from translog, total size: {} bytes", operations.size(), currentBatchSize);
        }
        return operations;
    }
}
