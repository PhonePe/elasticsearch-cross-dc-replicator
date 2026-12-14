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

package com.phonepe.platform.es.connector.sink.processors.metadata;

import static com.phonepe.plaftorm.es.replicator.commons.utils.CommonUtility.INDEX_REPLICATION_ENABLED;
import static com.phonepe.plaftorm.es.replicator.commons.utils.CommonUtility.INDEX_REPLICATION_ROLE;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.MapDifference;
import com.google.common.collect.Maps;
import com.phonepe.plaftorm.es.replicator.commons.utils.CommonUtility;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.sink.SinkConnectorConfig;
import com.phonepe.platform.es.connector.sink.events.SinkEventsPublisher;
import com.phonepe.platform.es.replicator.models.ClusterRole;
import com.phonepe.platform.es.replicator.models.CreateIndexResponse;
import com.phonepe.platform.es.replicator.models.EsAliasMetadata;
import com.phonepe.platform.es.replicator.models.EsCreateIndexRequest;
import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import com.phonepe.platform.es.replicator.models.EsShardRouting;
import com.phonepe.platform.es.replicator.models.FetchIndicesMetadataRequest;
import com.phonepe.platform.es.replicator.models.GetIndexAndShardsMetadataResponse;
import com.phonepe.platform.es.replicator.models.UpdateSettingsResponse;
import com.phonepe.platform.es.replicator.models.changes.AliasAddRequest;
import com.phonepe.platform.es.replicator.models.changes.AliasChanges;
import com.phonepe.platform.es.replicator.models.changes.AliasRemoveRequest;
import com.phonepe.platform.es.replicator.models.metadata.impl.IndexMetadata;
import dev.failsafe.Failsafe;
import dev.failsafe.RetryPolicy;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class IndexMetadataMessageHandler {
    private final ESClient followerEsClient;
    private final SinkEventsPublisher sinkEventsPublisher;
    private final ObjectMapper objectMapper;
    private final RetryPolicy<EsIndexMetadata> indexCreationSuccessCheckPolicy;

    public IndexMetadataMessageHandler(final ESClient followerEsClient,
                                       final SinkEventsPublisher sinkEventsPublisher,
                                       final ObjectMapper objectMapper,
                                       SinkConnectorConfig sinkConnectorConfig) {
        this.followerEsClient = followerEsClient;
        this.sinkEventsPublisher = sinkEventsPublisher;
        this.objectMapper = objectMapper;
        this.indexCreationSuccessCheckPolicy = RetryPolicy.<EsIndexMetadata>builder()
                .handleResultIf(IndexMetadataMessageHandler::allShardActive)
                .withDelay(Duration.ofSeconds(sinkConnectorConfig.getIndexCreationCommandConfig().getRetryConfig().getDelayInSecs()))
                .withJitter(Duration.ofSeconds(sinkConnectorConfig.getIndexCreationCommandConfig().getRetryConfig().getJitterInSecs()))
                .withMaxRetries(sinkConnectorConfig.getIndexCreationCommandConfig().getRetryConfig().getMaxRetries())
                .onFailedAttempt(event -> log.error(" All index shards are not active: {}", event.getLastResult(), event.getLastException()))
                .onSuccess(event -> {
                    log.debug("All shards are active for index.. {}", event.getResult().getIndexName());
                    sinkEventsPublisher.fireIndexCreationSuccessEvent(event.getResult());
                })
                .build();
    }

    private EsIndexMetadata getIndexMetadataForIndex(String indexName) throws IOException {
        GetIndexAndShardsMetadataResponse response = followerEsClient.getIndexAndShardsMetadata(FetchIndicesMetadataRequest.builder()
                .build());

        return getFilteredResponse(response, indexName);
    }

    private EsIndexMetadata getIndexMetadataForIndex(String indexName, String indexUuid) throws IOException {
        GetIndexAndShardsMetadataResponse response = followerEsClient.getIndexAndShardsMetadata(FetchIndicesMetadataRequest.builder()
                .indexName(indexName)
                .indexUuid(indexUuid)
                .build());
        return getFilteredResponse(response, indexName);
    }

    private EsIndexMetadata getFilteredResponse(GetIndexAndShardsMetadataResponse response, String indexName) {
        return response.getIndexMetadatas().stream()
                .filter(x -> x.getIndexName().equals(indexName))
                .findFirst()
                .orElse(null);
    }

    private static boolean allShardActive(EsIndexMetadata esIndexMetadata) {
        return esIndexMetadata == null || esIndexMetadata.getShardRoutings().stream()
                .filter(EsShardRouting::isPrimary)
                .anyMatch(esShardRouting -> !esShardRouting.isActive());
    }

    /*
           We need to pass followerIndexUUid Everywhere because it's different in source and sink
     */
    void handle(IndexMetadata indexMetadata) {
        try {
            EsIndexMetadata esIndexMetadata = indexMetadata.getEsIndexMetadata();
            EsIndexMetadata sinkIndexMetaData = getIndexMetadataForIndex(esIndexMetadata.getIndexName());

            if (sinkIndexMetaData == null) { // not found on replica
                log.error("Didn't find any index with name: {} in the replica cluster", esIndexMetadata.getIndexName());
                log.info("Initiating Index creation {}", esIndexMetadata.getIndexName());
                createIndex(esIndexMetadata);

                sinkIndexMetaData = Failsafe.with(indexCreationSuccessCheckPolicy)
                        .get(() -> getIndexMetadataForIndex(esIndexMetadata.getIndexName()));
            }

            createMapping(esIndexMetadata, sinkIndexMetaData);

            addOrRemoveAlias(esIndexMetadata, sinkIndexMetaData);

            updateSettings(esIndexMetadata, sinkIndexMetaData);

        } catch (IOException e) {
            log.error("Got exception while handling metadata {}", indexMetadata.getEsIndexMetadata().getIndexName(), e);
        }
    }

    public EsIndexMetadata createIndex(EsIndexMetadata esIndexMetadata) {
        try {
            CreateIndexResponse resp = followerEsClient.createIndex(EsCreateIndexRequest.builder()
                    .indexName(esIndexMetadata.getIndexName())
                    .settings(getSettingsForIndexCreation(esIndexMetadata))
                    .build());

            if (resp.isSuccess()) {
                log.info("Created index {}", esIndexMetadata);
                EsIndexMetadata current = getIndexMetadataForIndex(esIndexMetadata.getIndexName(), esIndexMetadata.getIndexUUID());
                sinkEventsPublisher.fireIndexCreationSuccessEvent(current);
                return current;
            } else {
                log.info("Failed creating the index {}", resp);
                sinkEventsPublisher.fireIndexCreationFailureEvent(esIndexMetadata, String.valueOf(resp.isSuccess()));
            }
        } catch (Exception e) {
            log.info("Failed creating the index {}", esIndexMetadata, e);
            sinkEventsPublisher.fireIndexCreationFailureEvent(esIndexMetadata, e.getMessage());
        }
        return null;
    }

    private Map<String, Object> getSettingsForIndexCreation(EsIndexMetadata esIndexMetadata) throws JsonProcessingException {
        Map<String, Object> settings = CommonUtility.getSettings(objectMapper, esIndexMetadata.getSettings());
        settings.put(INDEX_REPLICATION_ENABLED, Boolean.TRUE.toString());
        settings.put(INDEX_REPLICATION_ROLE, ClusterRole.SINK.name());
        return settings;
    }

    private void createMapping(EsIndexMetadata esIndexMetadata, EsIndexMetadata current) throws IOException {
        if (current != null && esIndexMetadata != null && esIndexMetadata.getMapping() != null && !(esIndexMetadata.getMapping().equals(current.getMapping()))) {
            log.info("Mapping has been updated on source cluster.. Updating on the replica cluster");

            if (esIndexMetadata.getMapping() != null) {
                followerEsClient.createMappings(current.getIndexName(),
                        esIndexMetadata.getMapping(),
                        esIndexMetadata.getMappingType());
                log.info("Mapping has been updated on the replica cluster {} ", current.getIndexName());
                sinkEventsPublisher.fireMappingCreationSuccessEvent(esIndexMetadata);
            } else {
                log.info("Found mapping as null..{}", esIndexMetadata);
                sinkEventsPublisher.fireMappingCreationFailureEvent(esIndexMetadata, "FOUND_NULL_MAPPING");
            }
        }
    }

    public void addOrRemoveAlias(final EsIndexMetadata esIndexMetadata, final EsIndexMetadata current) {
        if (esIndexMetadata.getAliases() == null || current == null) {
            return;
        }

        try {
            List<AliasChanges> changes = getAliasChangesRequest(current, esIndexMetadata, esIndexMetadata.getIndexName());
            if (!changes.isEmpty()) {

                followerEsClient.updateAlias(esIndexMetadata.getIndexName(), changes);
                sinkEventsPublisher.fireAliasChangeSuccessEvent(esIndexMetadata);
                log.info("Updated alias {} {}", esIndexMetadata.getIndexName(), esIndexMetadata.getAliases());
            }
        } catch (Exception e) {
            log.error("Exception while creating/updating alias {} ", esIndexMetadata.getIndexName(), e);
            sinkEventsPublisher.fireAliasChangeFailureEvent(esIndexMetadata, e);
        }
    }

    private void updateSettings(EsIndexMetadata sourceIndexMetaData, EsIndexMetadata sinkIndexMetaData) throws IOException {
        if (sourceIndexMetaData != null && sinkIndexMetaData != null) {
            try {
                Map<String, Object> delta = getSettingsDelta(sourceIndexMetaData, sinkIndexMetaData);
                if (sourceIndexMetaData.getSettings() != null && !delta.isEmpty()) {
                    log.info("Updating Settings {} {} {}", sinkIndexMetaData.getIndexName(), sinkIndexMetaData.getIndexUUID(), delta);
                    UpdateSettingsResponse updateSettingsResponse = followerEsClient.updateSettings(sinkIndexMetaData.getIndexName(), delta);
                    sinkEventsPublisher.fireSettingsUpdateSuccessEvent(sinkIndexMetaData, delta);
                    log.info("Updated Settings for index {} {}", sinkIndexMetaData.getIndexName(), updateSettingsResponse.isSuccess());
                }
            }
            catch (Exception e) {
                log.error("Error while updating settings for index {} with exception: ", sinkIndexMetaData.getIndexName(), e);
                sinkEventsPublisher.fireSettingsUpdateFailureEvent(sinkIndexMetaData, e);
            }
        }
    }

    private List<AliasChanges> getAliasChangesRequest(final EsIndexMetadata sinkIndexMetaData,
                                                      final EsIndexMetadata sourceIndexMetaData,
                                                      final String indexName) {

        Map<String, EsAliasMetadata> aliasesFromSource = sourceIndexMetaData.getAliases().stream()
                .collect(Collectors.toMap(EsAliasMetadata::getAlias, Function.identity()));

        Map<String, EsAliasMetadata> aliasesInSink = sinkIndexMetaData.getAliases().stream()
                .collect(Collectors.toMap(EsAliasMetadata::getAlias, Function.identity()));

        Set<String> sourceAliases = aliasesFromSource.keySet();
        Set<String> sinkAliases = aliasesInSink.keySet();

        Set<String> aliasesToAdd = new HashSet<>(sourceAliases);
        aliasesToAdd.removeAll(sinkAliases);

        Set<String> aliasesToRemove = new HashSet<>(sinkAliases);
        aliasesToRemove.removeAll(sourceAliases);

        Set<String> aliasesToUpdate = new HashSet<>(sourceAliases);
        aliasesToUpdate.retainAll(sinkAliases);
        aliasesToUpdate.removeIf(alias -> aliasesFromSource.get(alias).equals(aliasesInSink.get(alias)));

        List<AliasChanges> aliasChanges = new ArrayList<>();

        aliasChanges.addAll(aliasesToAdd.stream()
                .map(alias -> AliasChanges.builder()
                        .add(getAliasAddRequest(aliasesFromSource.get(alias), indexName))
                        .build())
                .collect(Collectors.toList()));

        aliasChanges.addAll(aliasesToUpdate.stream()
                .map(alias -> AliasChanges.builder()
                        .add(getAliasAddRequest(aliasesFromSource.get(alias), indexName))
                        .build())
                .collect(Collectors.toList()));

        aliasChanges.addAll(aliasesToRemove.stream()
                .map(alias -> AliasChanges.builder()
                        .remove(getAliasRemoveRequest(alias, indexName))
                        .build())
                .collect(Collectors.toList()));

        return aliasChanges;
    }


    private AliasAddRequest getAliasAddRequest(final EsAliasMetadata aliasMetadata, final String indexName) {
        return AliasAddRequest.builder()
                .index(indexName)
                .alias(aliasMetadata.getAlias())
                .indexRouting(aliasMetadata.getIndexRouting())
                .writeIndex(aliasMetadata.getWriteIndex())
                .searchRouting(aliasMetadata.getSearchRouting())
                .isHidden(aliasMetadata.getIsHidden())
                .build();
    }

    private AliasRemoveRequest getAliasRemoveRequest(final String alias, final String indexName) {
        return AliasRemoveRequest.builder()
                .alias(alias)
                .index(indexName)
                .build();
    }


    /**
        We have to stop role to be updated by clusterRole SOURCE
     */
    private Map<String, Object> getSettingsDelta(EsIndexMetadata sourceIndexMetaData, EsIndexMetadata sinkIndexMetaData) throws JsonProcessingException {
        Map<String, Object> sourceSettings = CommonUtility.getSettings(objectMapper, sourceIndexMetaData.getSettings());
        Map<String, Object> sinkSettings = CommonUtility.getSettings(objectMapper, sinkIndexMetaData.getSettings());

        MapDifference<String, Object> diff = Maps.difference(sourceSettings, sinkSettings);

        Map<String, Object> delta = new HashMap<>(diff.entriesOnlyOnLeft());

        for (Map.Entry<String, MapDifference.ValueDifference<Object>> comm : diff.entriesDiffering().entrySet()) {
            delta.put(comm.getKey(), comm.getValue().leftValue());
        }
        delta.remove(INDEX_REPLICATION_ROLE);
        delta.remove("index.uuid");
        delta.remove("index.creation_date");
        return delta;
    }
}
