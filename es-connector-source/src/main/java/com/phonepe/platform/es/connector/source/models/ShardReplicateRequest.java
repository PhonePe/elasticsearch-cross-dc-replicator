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

package com.phonepe.platform.es.connector.source.models;

import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import com.phonepe.platform.es.replicator.models.EsShardRouting;
import com.phonepe.platform.es.replicator.models.ShardId;
import lombok.Builder;
import lombok.Value;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;

@Value
@Builder
public class ShardReplicateRequest {
    @NotNull
    String currentNodeId;

    @Valid
    @NotNull
    EsIndexMetadata indexMetadata;

    @Valid
    @NotNull
    EsShardRouting shardRouting;

    public String getShardId() {
        return fromShardRouting(shardRouting);
    }

    public static String getShardId(String indexName, int shardId) {
        return String.format("%s:%d", indexName, shardId);
    }

    public static String fromShardRouting(EsShardRouting routing) {
        return getShardId(routing.getIndexName(), routing.getShardId());
    }

    public ShardId getEsShardId() {
        return shardRouting.getEsShardId();
    }
}
