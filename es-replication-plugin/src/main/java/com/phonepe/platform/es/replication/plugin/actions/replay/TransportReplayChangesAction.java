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

package com.phonepe.platform.es.replication.plugin.actions.replay;

import com.phonepe.platform.es.replication.plugin.metrics.MetricsHandler;
import com.phonepe.platform.es.replicator.models.ErrorCode;
import lombok.val;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.replication.TransportWriteAction;
import org.elasticsearch.cluster.action.shard.ShardStateAction;
import org.elasticsearch.cluster.block.ClusterBlockLevel;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.inject.Inject;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.index.mapper.MapperParsingException;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.indices.ExecutorSelector;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

public class TransportReplayChangesAction extends TransportWriteAction<ReplayChangesRequest, ReplayChangesRequest, ReplayChangesResponse> {

    private static final Logger log = LogManager.getLogger(TransportReplayChangesAction.class);
    private final MetricsHandler metricsHandler;

    @Override
    protected ClusterBlockLevel globalBlockLevel() {
        return null;
    }

    @Override
    public ClusterBlockLevel indexBlockLevel() {
        return null;
    }
    @Inject
    @SuppressWarnings("java:S107") // Constructor has 10 parameters (max allowed is 7)
    public TransportReplayChangesAction(final Settings settings,
                                        final TransportService transportService,
                                        final ClusterService clusterService,
                                        final IndicesService indicesService,
                                        final ThreadPool threadPool,
                                        final ShardStateAction shardStateAction,
                                        final ActionFilters actionFilters,
                                        final IndexingPressure indexingPressure,
                                        final SystemIndices systemIndices,
                                        final MetricsHandler metricsHandler) {
        super(settings,
                ReplayChangesAction.ACTION_NAME,
                transportService,
                clusterService,
                indicesService,
                threadPool,
                shardStateAction,
                actionFilters,
                ReplayChangesRequest::new,
                ReplayChangesRequest::new,
                ExecutorSelector::getWriteExecutorForShard,
                false,
                indexingPressure,
                systemIndices);
        this.metricsHandler = metricsHandler;
    }

    @Override
    protected ReplayChangesResponse newResponseInstance(final StreamInput streamInput) throws IOException {
        return new ReplayChangesResponse(streamInput);
    }

    @Override
    protected void shardOperationOnPrimary(final ReplayChangesRequest request, final IndexShard primaryShard,
                                           final ActionListener<PrimaryResult<ReplayChangesRequest, ReplayChangesResponse>> listener) {
        // TODO Check index blocks

        Translog.Location location = null;
        long lastSuccessfulSequence = -1;
        long lastLocalCheckpointSequence = -1;
        long lastGlobalCheckpointSequence = -1;

        log.debug("IndexShard: {}, No of changes: {}", primaryShard.shardId(), request.getChanges().size());

        long startTime = System.currentTimeMillis();
        for(Translog.Operation incomingOp: request.getChanges()) {
            Translog.Operation operation = translate(incomingOp, primaryShard.getOperationPrimaryTerm());
            try {
                if (primaryShard.getMaxSeqNoOfUpdatesOrDeletes() < request.getMaxSeqNoOfUpdatesOrDeletes()) {
                    primaryShard.advanceMaxSeqNoOfUpdatesOrDeletes(request.getMaxSeqNoOfUpdatesOrDeletes());
                }

                val result = primaryShard.applyTranslogOperation(operation, Engine.Operation.Origin.PRIMARY);

                log.debug("ShardId: {}, Seq no: {}, result: {}, opType: {}, failure: {}",
                        primaryShard.shardId(),
                        operation.seqNo(), result.getResultType(), result.getOperationType(),
                        Objects.requireNonNullElse(result.getFailure(), ""));

                if (requiresMappingUpdate(result)) {
                    val response = new ReplayChangesResponse();
                    response.setSuccess(false);
                    response.setLastSuccessfulSeqNo(lastSuccessfulSequence);
                    response.setErrorCode(ErrorCode.MAPPING_UPDATE_REQUIRED);

                    log.debug("Mapping updated is required for shard: {}", primaryShard.shardId());
                    listener.onResponse(new WritePrimaryResult<>(request, response, location,
                            null,
                            primaryShard, log));
                    return;
                }

                lastSuccessfulSequence = operation.seqNo();
                lastLocalCheckpointSequence = primaryShard.getLocalCheckpoint();
                lastGlobalCheckpointSequence = primaryShard.getLastKnownGlobalCheckpoint();
                location = syncOperationResultOrThrow(result, location);
                long endTime = System.currentTimeMillis();
                metricsHandler.recordGetReplayChangesMetrics(startTime, endTime);
            } catch (Exception e) {
                log.warn("Error occurred ShardId: {}, Seq no: {}",
                        primaryShard.shardId(),
                        operation.seqNo(), e);
                val response = new ReplayChangesResponse();
                if (e instanceof VersionConflictEngineException) {
                    log.warn("Version conflict when applying update to shard: {}, translog: {}", primaryShard.shardId(), incomingOp, e);
                    continue;
                } else {
                    response.setSuccess(false);
                    response.setErrorCode(ErrorCode.UNKNOWN);
                    setLastKnownSequences(response, lastSuccessfulSequence, lastLocalCheckpointSequence, lastGlobalCheckpointSequence);
                }
                log.error("Error applying translog: {}", request, e);
                metricsHandler.recordGetReplayChangesFailureMetrics();
                listener.onResponse(new WritePrimaryResult<>(request, response, location, e, primaryShard, log));
                return;
            }
        }

        val response = new ReplayChangesResponse();
        response.setSuccess(true);
        setLastKnownSequences(response, lastSuccessfulSequence, lastLocalCheckpointSequence, lastGlobalCheckpointSequence);
        listener.onResponse(new WritePrimaryResult<>(request, response, location, null, primaryShard, log));
    }

    private static void setLastKnownSequences(ReplayChangesResponse response, long lastSuccessfulSequence, long lastLocalCheckpointSequence, long lastGlobalCheckpointSequence) {
        response.setLastSuccessfulSeqNo(lastSuccessfulSequence);
        response.setLocalCheckpoint(lastLocalCheckpointSequence);
        response.setGlobalCheckpoint(lastGlobalCheckpointSequence);
    }

    @Override
    protected void dispatchedShardOperationOnPrimary(final ReplayChangesRequest request, final IndexShard indexShard, final ActionListener<PrimaryResult<ReplayChangesRequest, ReplayChangesResponse>> actionListener) {
        shardOperationOnPrimary(request, indexShard, actionListener);
    }

    @Override
    protected void dispatchedShardOperationOnReplica(final ReplayChangesRequest replayChangesRequest, final IndexShard indexShard, final ActionListener<ReplicaResult> actionListener) {
        ActionListener.completeWith(actionListener, () -> shardOperationOnReplica(replayChangesRequest, indexShard));
    }

    protected WriteReplicaResult<ReplayChangesRequest> shardOperationOnReplica(final ReplayChangesRequest request, final IndexShard replicaShard) throws Exception {

        log.debug("Applying operation on replica: {}", request);
        final AtomicReference<Translog.Location> location = new AtomicReference<>();

        for(Translog.Operation incomingOp: request.getChanges()) {
            Translog.Operation operation = translate(incomingOp, replicaShard.getOperationPrimaryTerm());

            try {
                val result = replicaShard.applyTranslogOperation(operation, Engine.Operation.Origin.REPLICA);
                if (requiresMappingUpdate(result)) {
                    log.debug("Apply Result : reqdMappUpdate {}, resultType: {}, resultFailure:{}", result.getRequiredMappingUpdate(), result.getResultType()
                            , result.getFailure());
                    return new WriteReplicaResult<>(request, location.get(), null,
                            replicaShard, log);
                }
                location.set(syncOperationResultOrThrow(result, location.get()));
            } catch (VersionConflictEngineException vce) {
                log.warn("Encountered VCEE. Operation would be considered success", vce);
            }
        }

        return new WriteReplicaResult<>(request, location.get(), null, replicaShard, log);
    }

    boolean requiresMappingUpdate(Engine.Result result) {
        return result.getResultType() == Engine.Result.Type.MAPPING_UPDATE_REQUIRED || result.getFailure() instanceof MapperParsingException;
    }

    private Translog.Operation translate(Translog.Operation operation, long operationPrimaryTerm) {
        switch (operation.opType()) {
            case CREATE:
            case INDEX:
                Translog.Index sourceOp = (Translog.Index) operation;
                return new Translog.Index(
                        sourceOp.type(),
                        sourceOp.id(),
                        sourceOp.seqNo(),
                        operationPrimaryTerm,
                        sourceOp.version(),
                        sourceOp.source().toBytesRef().bytes,
                        sourceOp.routing(),
                        IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP);
            case DELETE:
                Translog.Delete deleteOp = (Translog.Delete) operation;
                return new Translog.Delete(deleteOp.type(),
                        deleteOp.id(),
                        deleteOp.uid(),
                        deleteOp.seqNo(),
                        operationPrimaryTerm,
                        deleteOp.version());
            case NO_OP:
                Translog.NoOp noOp = (Translog.NoOp) operation;
                return new Translog.NoOp(noOp.seqNo(), operationPrimaryTerm, noOp.reason());
        }

        throw new IllegalStateException("Unrecognized operationType" + operation.opType());
    }

}
