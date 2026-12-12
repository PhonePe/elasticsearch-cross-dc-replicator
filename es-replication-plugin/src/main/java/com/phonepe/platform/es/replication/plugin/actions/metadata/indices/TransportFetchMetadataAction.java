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

package com.phonepe.platform.es.replication.plugin.actions.metadata.indices;

import com.phonepe.platform.es.replication.plugin.metrics.MetricsHandler;
import com.phonepe.platform.es.replicator.models.EsAliasMetadata;
import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import com.phonepe.platform.es.replicator.models.EsShardRouting;
import lombok.extern.slf4j.Slf4j;
import lombok.val;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.master.TransportMasterNodeReadAction;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.inject.Inject;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static com.phonepe.platform.es.replication.plugin.ReplicationPlugin.FETCH_METADATA_THREADPOOL_NAME;
@Slf4j
public class TransportFetchMetadataAction extends TransportMasterNodeReadAction<GetIndexAndShardsMetadataRequest, FetchIndicesMetadataResponse> {

    private final MetricsHandler metricsHandler;

    @Inject
    public TransportFetchMetadataAction(final TransportService transportService,
                                        final ClusterService clusterService,
                                        final ThreadPool threadPool,
                                        final ActionFilters actionFilters,
                                        final IndexNameExpressionResolver indexNameExpressionResolver,
                                        final MetricsHandler metricsHandler) {
        super(FetchIndexMetadataAction.ACTION_NAME,
                transportService,
                clusterService,
                threadPool,
                actionFilters,
                GetIndexAndShardsMetadataRequest::new,
                indexNameExpressionResolver,
                FetchIndicesMetadataResponse::new,
                threadPool.executor(FETCH_METADATA_THREADPOOL_NAME));
        this.metricsHandler = metricsHandler;
    }

    @Override
    protected void masterOperation(Task task,
                                   GetIndexAndShardsMetadataRequest request,
                                   ClusterState state,
                                   ActionListener<FetchIndicesMetadataResponse> listener) {
        try {
            long startTime = System.currentTimeMillis();
            List<EsIndexMetadata> indexMetadatas = getEsIndexMetadata(request, state);
            listener.onResponse(new FetchIndicesMetadataResponse(indexMetadatas));
            long endTime = System.currentTimeMillis();
            metricsHandler.recordTransportFetchMetaDataMetrics(startTime, endTime);
        } catch (Exception e) {
            log.error("Error while fetching index metadata ", e);
            metricsHandler.recordTransportFetchMetaDataFailureMetrics();
            listener.onFailure(e);
        }
    }

    @Override
    protected ClusterBlockException checkBlock(GetIndexAndShardsMetadataRequest request, ClusterState state) {
        return null;
    }



    private List<EsIndexMetadata> getEsIndexMetadata(final GetIndexAndShardsMetadataRequest request,
                                                     final ClusterState state) {

        log.info("Getting metadata for {}:{}", request.indexName, request.indexUuid);

        final Map<String, IndexMetadata> indices = Strings.isNullOrEmpty(request.getIndexName()) || Strings.isNullOrEmpty(request.getIndexUuid())
                                             ? state.metadata().getIndices()
                                             : Map.of(request.getIndexName(), state.getMetadata().getIndices().get(request.getIndexName()));

        if (indices == null) {
            return new ArrayList<>();
        }

        List<EsShardRouting> shardRoutings = state
                .routingTable()
                .allShards()
                .map(this::translateShardRouting)
                .collect(Collectors.toList());

        Map<String, List<EsShardRouting>> routingsMap = shardRoutings.stream()
                .collect(Collectors.groupingBy(EsShardRouting::getIndexName));

        Set<EsIndexMetadata> indexMetadatas = new HashSet<>();
        indices.values().forEach(indexMetaData -> indexMetadatas.add(buildEsIndexMetadata(indexMetaData, routingsMap)));
        val resp =  new ArrayList<>(indexMetadatas);
        log.info("Index metadata to send {}", resp.size());
        return resp;
    }

    private EsShardRouting translateShardRouting(final ShardRouting shardRouting) {

        return EsShardRouting.builder()
                .shardId(shardRouting.id())
                .indexName(shardRouting.getIndexName())
                .primary(shardRouting.primary())
                .state(shardRouting.state().name())
                .assignedToNode(shardRouting.assignedToNode())
                .active(shardRouting.active())
                .nodeId(shardRouting.currentNodeId())
                .build();
    }

    private List<EsAliasMetadata> getAliasMetaData(List<AliasMetadata> aliasMetadata){
        return aliasMetadata.stream().map(data-> EsAliasMetadata.builder()
                .alias(data.alias())
                .indexRouting(data.indexRouting())
                .searchRouting(data.searchRouting())
                .writeIndex(data.writeIndex())
                .isHidden(data.isHidden())
                .build()).collect(Collectors.toList());
    }
    private List<AliasMetadata> getEsAliasMetaData(Map<String, AliasMetadata> alias){
        return new ArrayList<>(alias.values());
    }

    private EsIndexMetadata buildEsIndexMetadata(IndexMetadata indexMetaData,
                                               Map<String, List<EsShardRouting>> routingsMap){
            return EsIndexMetadata.builder()
                    .indexName(indexMetaData.getIndex().getName())
                    .indexUUID(indexMetaData.getIndexUUID())
                    .noOfShards(indexMetaData.getNumberOfShards())
                    .noOfReplicas(indexMetaData.getNumberOfReplicas())
                    .state(indexMetaData.getState().name())
                    .mappingVersion(indexMetaData.getMappingVersion())
                    .mapping(indexMetaData.mapping() != null ? indexMetaData.mapping().source().toString() : null)
                    .mappingType(indexMetaData.mapping() != null ? indexMetaData.mapping().type() : null)
                    .shardRoutings(routingsMap.getOrDefault(indexMetaData.getIndex().getName(), Collections.emptyList()))
                    .settings(indexMetaData.getSettings().toString())
                    .aliases(getAliasMetaData(getEsAliasMetaData(indexMetaData.getAliases())))
                    .build();
    }
}
