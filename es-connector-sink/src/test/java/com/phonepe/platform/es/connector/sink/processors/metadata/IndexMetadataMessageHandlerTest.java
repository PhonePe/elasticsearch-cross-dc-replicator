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

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.sink.SinkConnectorConfig;
import com.phonepe.platform.es.connector.sink.config.IndexCreationCommandConfig;
import com.phonepe.platform.es.connector.sink.config.ReplicationLagMonitorTaskConfig;
import com.phonepe.platform.es.connector.sink.config.TranslogChangesStreamProcessorConfig;
import com.phonepe.platform.es.connector.sink.events.SinkEventsPublisher;
import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import com.phonepe.platform.es.replicator.models.EsShardRouting;
import com.phonepe.platform.es.replicator.models.GetIndexAndShardsMetadataResponse;
import com.phonepe.platform.es.replicator.models.UpdateSettingsResponse;
import com.phonepe.platform.es.replicator.models.metadata.impl.IndexMetadata;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class IndexMetadataMessageHandlerTest {

    @Mock
    private ESClient followerEsClient;

    @Mock
    private SinkEventsPublisher sinkEventsPublisher;

    private final ObjectMapper objectMapper = new ObjectMapper();

    private IndexMetadataMessageHandler handler;

    @BeforeEach
    void setUp() {
        SinkConnectorConfig config = SinkConnectorConfig.builder()
                .indexCreationCommandConfig(IndexCreationCommandConfig.builder()
                        .retryConfig(IndexCreationCommandConfig.RetryConfig.builder()
                                .delayInSecs(10)
                                .jitterInSecs(1)
                                .maxRetries(1)
                                .build())
                        .build())
                .translogChangesStreamProcessorConfig(TranslogChangesStreamProcessorConfig.builder()
                        .retryConfig(TranslogChangesStreamProcessorConfig.TranslogChangeRetryConfig.builder()
                                .delayInSecs(1)
                                .maxRetries(1)
                                .build())
                        .build())
                .replicationLagMonitorTaskConfig(ReplicationLagMonitorTaskConfig.builder()
                        .build())
                .build();

        handler = new IndexMetadataMessageHandler(followerEsClient, sinkEventsPublisher, objectMapper, config);
    }

    private EsIndexMetadata buildIndexMetadata(String indexName, String uuid, String settingsJson) {
        return EsIndexMetadata.builder()
                .indexName(indexName)
                .indexUUID(uuid)
                .mappingVersion(1)
                .noOfReplicas(1)
                .noOfShards(1)
                .state("open")
                .mapping("{}")
                .aliases(Collections.emptyList())
                .settings(settingsJson)
                .shardRoutings(List.of(EsShardRouting.builder()
                        .primary(true)
                        .active(true)
                        .shardId(0)
                        .build()))
                .build();
    }

    @Test
    void handle_shouldNotUpdateSettings_whenOnlyExcludedKeysAreDifferent() throws IOException {
        String sourceSettings = objectMapper.writeValueAsString(Map.of(
                "index.number_of_shards", "5",
                "index.creation_date", "1759745076222",
                "index.uuid", "source-uuid-abc",
                "index.replication.role", "SOURCE"
        ));

        String sinkSettings = objectMapper.writeValueAsString(Map.of(
                "index.number_of_shards", "5",
                "index.creation_date", "9999999999999",
                "index.uuid", "sink-uuid-xyz",
                "index.replication.role", "SINK"
        ));

        EsIndexMetadata sourceIndex = buildIndexMetadata("test-index", "source-uuid-abc", sourceSettings);
        EsIndexMetadata sinkIndex = buildIndexMetadata("test-index", "sink-uuid-xyz", sinkSettings);

        GetIndexAndShardsMetadataResponse response = GetIndexAndShardsMetadataResponse.builder()
                .indexMetadatas(List.of(sinkIndex))
                .build();
        when(followerEsClient.getIndexAndShardsMetadata(any())).thenReturn(response);

        IndexMetadata indexMetadata = IndexMetadata.builder()
                .indexMetadata(sourceIndex)
                .build();

        handler.handle(indexMetadata);

        verify(followerEsClient, never()).updateSettings(anyString(), any(Map.class));
    }

    @Test
    void handle_shouldUpdateSettings_withOnlyRealChanges_excludingCreationDateUuidAndRole() throws IOException {
        String sourceSettings = objectMapper.writeValueAsString(Map.of(
                "index.number_of_shards", "5",
                "index.number_of_replicas", "2",
                "index.creation_date", "1759745076222",
                "index.uuid", "source-uuid-abc",
                "index.replication.role", "SOURCE"
        ));

        String sinkSettings = objectMapper.writeValueAsString(Map.of(
                "index.number_of_shards", "5",
                "index.number_of_replicas", "1",
                "index.creation_date", "9999999999999",
                "index.uuid", "sink-uuid-xyz",
                "index.replication.role", "SINK"
        ));

        EsIndexMetadata sourceIndex = buildIndexMetadata("test-index", "source-uuid-abc", sourceSettings);
        EsIndexMetadata sinkIndex = buildIndexMetadata("test-index", "sink-uuid-xyz", sinkSettings);

        GetIndexAndShardsMetadataResponse response = GetIndexAndShardsMetadataResponse.builder()
                .indexMetadatas(List.of(sinkIndex))
                .build();
        when(followerEsClient.getIndexAndShardsMetadata(any())).thenReturn(response);
        when(followerEsClient.updateSettings(anyString(), any(Map.class)))
                .thenReturn(UpdateSettingsResponse.builder().success(true).build());

        IndexMetadata indexMetadata = IndexMetadata.builder()
                .indexMetadata(sourceIndex)
                .build();

        handler.handle(indexMetadata);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<String, Object>> deltaCaptor = ArgumentCaptor.forClass(Map.class);
        verify(followerEsClient).updateSettings(eq("test-index"), deltaCaptor.capture());

        Map<String, Object> capturedDelta = deltaCaptor.getValue();

        assertEquals(1, capturedDelta.size());
        assertEquals("2", capturedDelta.get("index.number_of_replicas"));

        assertFalse(capturedDelta.containsKey("index.creation_date"));
        assertFalse(capturedDelta.containsKey("index.uuid"));
        assertFalse(capturedDelta.containsKey("index.replication.role"));
    }

    @Test
    void handle_shouldNotUpdateSettings_whenSettingsAreIdentical() throws IOException {
        String settings = objectMapper.writeValueAsString(Map.of(
                "index.number_of_shards", "5",
                "index.number_of_replicas", "1",
                "index.creation_date", "1759745076222",
                "index.uuid", "same-uuid",
                "index.replication.role", "SINK"
        ));

        EsIndexMetadata sourceIndex = buildIndexMetadata("test-index", "same-uuid", settings);
        EsIndexMetadata sinkIndex = buildIndexMetadata("test-index", "same-uuid", settings);

        GetIndexAndShardsMetadataResponse response = GetIndexAndShardsMetadataResponse.builder()
                .indexMetadatas(List.of(sinkIndex))
                .build();
        when(followerEsClient.getIndexAndShardsMetadata(any())).thenReturn(response);

        IndexMetadata indexMetadata = IndexMetadata.builder()
                .indexMetadata(sourceIndex)
                .build();

        handler.handle(indexMetadata);

        verify(followerEsClient, never()).updateSettings(anyString(), any(Map.class));
    }
}





