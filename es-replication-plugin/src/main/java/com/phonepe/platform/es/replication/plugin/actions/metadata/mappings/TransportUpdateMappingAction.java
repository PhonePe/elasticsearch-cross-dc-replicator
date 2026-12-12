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

package com.phonepe.platform.es.replication.plugin.actions.metadata.mappings;

import com.phonepe.platform.es.replication.plugin.ReplicationPlugin;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.RequestValidators;
import org.elasticsearch.action.admin.indices.mapping.put.PutMappingClusterStateUpdateRequest;
import org.elasticsearch.action.admin.indices.mapping.put.PutMappingRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.action.support.master.TransportMasterNodeAction;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.MetadataMappingService;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.inject.Inject;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;


@Slf4j
public class TransportUpdateMappingAction  extends TransportMasterNodeAction<PutMappingRequest, AcknowledgedResponse> {

    private final MetadataMappingService metadataMappingService;
    private final RequestValidators<PutMappingRequest> requestValidators;

    @Inject
    public TransportUpdateMappingAction(TransportService transportService, ClusterService clusterService,
                                        ThreadPool threadPool,
                                        ActionFilters actionFilters,
                                        IndexNameExpressionResolver indexNameExpressionResolver,
                                        final MetadataMappingService metadataMappingService,
                                        final RequestValidators<PutMappingRequest> requestValidators) {
        super(UpdateMappingAction.ACTION_NAME, transportService, clusterService, threadPool, actionFilters, PutMappingRequest::new, indexNameExpressionResolver, AcknowledgedResponse::readFrom, threadPool.executor(ReplicationPlugin.REPLICATOR_THREADPOOL_NAME));
        this.requestValidators = requestValidators;
        this.metadataMappingService = metadataMappingService;
    }

    @Override
    protected void masterOperation(Task task,
                                   PutMappingRequest request,
                                   ClusterState state,
                                   ActionListener<AcknowledgedResponse> listener) throws Exception {
        try {
            final Index[] concreteIndices = resolveIndices(state, request, indexNameExpressionResolver);

            requestValidators.validateRequest(request, state, concreteIndices)
                    .ifPresentOrElse(listener::onFailure, () -> {
                        try {
                            performMappingUpdate(concreteIndices, request, listener, metadataMappingService);
                        } catch (IOException e) {
                            throw new ElasticsearchException(e);
                        }
                    });
        } catch (IndexNotFoundException ex) {
            log.error("failed to put mappings on indices [{}]", request.indices(), ex);
            throw ex;
        }
    }

    Index[] resolveIndices(final ClusterState state, PutMappingRequest request, final IndexNameExpressionResolver iner) {
        if (request.getConcreteIndex() == null) {
            if (request.writeIndexOnly()) {
                List<Index> indices = new ArrayList<>();
                for (String indexExpression : request.indices()) {
                    indices.add(iner.concreteWriteIndex(state, request.indicesOptions(), indexExpression,
                            request.indicesOptions().allowNoIndices(), request.includeDataStreams()));
                }
                return indices.toArray(Index.EMPTY_ARRAY);
            } else {
                return iner.concreteIndices(state, request);
            }
        } else {
            return new Index[]{request.getConcreteIndex()};
        }
    }

    @Override
    protected ClusterBlockException checkBlock(PutMappingRequest request, ClusterState state) {
        return null;
    }

    void performMappingUpdate(Index[] concreteIndices,
                                     PutMappingRequest request,
                                     ActionListener<AcknowledgedResponse> listener,
                                     MetadataMappingService metadataMappingService) throws IOException {

        PutMappingClusterStateUpdateRequest updateRequest = new PutMappingClusterStateUpdateRequest(request.source())
                .ackTimeout(request.ackTimeout())
                .masterNodeTimeout(request.masterNodeTimeout())
                .indices(concreteIndices);

        metadataMappingService.putMapping(updateRequest, new ActionListener<>() {

            @Override
            public void onResponse(AcknowledgedResponse acknowledgedResponse) {
                listener.onResponse(acknowledgedResponse);
            }

            @Override
            public void onFailure(Exception t) {
                log.error("failed to put mappings on indices {}", Arrays.asList(concreteIndices), t);
                listener.onFailure(t);
            }
        });
    }
}
