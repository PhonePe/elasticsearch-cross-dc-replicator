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

import com.phonepe.platform.es.replicator.models.EsAliasMetadata;
import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import com.phonepe.platform.es.replicator.models.EsShardRouting;
import java.io.IOException;
import lombok.val;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

import java.util.List;

public class FetchIndicesMetadataResponseTest extends AbstractWireSerializingTestCase<FetchIndicesMetadataResponse> {

    @Override
    protected Writeable.Reader<FetchIndicesMetadataResponse> instanceReader() {
        return FetchIndicesMetadataResponse::new;
    }

    @Override
    protected FetchIndicesMetadataResponse createTestInstance() {
        Settings.Builder settingsBuilder = Settings.builder();
        settingsBuilder.put("index.codec", "lucene_default");
        settingsBuilder.put("index.compound_format", "false");
        settingsBuilder.put("index.creation_date", "1713767926671");
        settingsBuilder.put("index.force_memory_term_dictionary", "true");
        settingsBuilder.put("index.number_of_replicas", "1");
        settingsBuilder.put("index.number_of_shards", "2");
        settingsBuilder.put("index.provided_name", "test-index");
        settingsBuilder.put("index.routing.allocation.include._tier_preference", "data_content");
        settingsBuilder.put("index.shard.check_on_startup", "true");
        settingsBuilder.put("index.tests.seed", "-3739648838639356853");
        settingsBuilder.put("index.translog.flush_threshold_size", "1pb");
        settingsBuilder.put("index.translog.sync_interval", "1452ms");
        settingsBuilder.put("index.unassigned.node_left.delayed_timeout", "0");
        settingsBuilder.put("index.uuid", "DTZiEVDpRoK0GRMuoFIgMQ");
        settingsBuilder.put("index.version.created", "7170899");
        val settings = settingsBuilder.build();

        return new FetchIndicesMetadataResponse(List.of(
                new EsIndexMetadata("test-index",
                        "DTZiEVDpRoK0GRMuoFIgMQ",
                        2,
                        2,
                        2,
                        IndexMetadata.State.OPEN.name(),
                        null,
                        List.of(new EsAliasMetadata("alias", "indexRouting", "searchRouting", true, false)),
                        settings.toString(),
                        null,
                        List.of(new EsShardRouting(ShardRoutingState.STARTED.name(), true, "12", 0, "test-index", true, true)))));
    }

    @Override
    protected FetchIndicesMetadataResponse mutateInstance(FetchIndicesMetadataResponse response)
            throws IOException {
        Settings.Builder settingsBuilder = Settings.builder();
        settingsBuilder.put("index.codec", "lucene_default");
        settingsBuilder.put("index.number_of_replicas", "2"); // Changed from 1 to 2
        settingsBuilder.put("index.number_of_shards", "3"); // Changed from 2 to 3
        settingsBuilder.put("index.provided_name", "test-index-mutated"); // Changed name
        settingsBuilder.put("index.uuid", "MutatedUUID123456789");
        val settings = settingsBuilder.build();

        return new FetchIndicesMetadataResponse(List.of(
                new EsIndexMetadata("test-index-mutated",
                        "MutatedUUID123456789",
                        3,
                        3,
                        2,
                        IndexMetadata.State.OPEN.name(),
                        null,
                        List.of(new EsAliasMetadata("alias-mutated", "indexRouting", "searchRouting", false, true)),
                        settings.toString(),
                        null,
                        List.of(new EsShardRouting(ShardRoutingState.STARTED.name(), false, "13", 0, "test-index-mutated", false, true)))));
    }
}
