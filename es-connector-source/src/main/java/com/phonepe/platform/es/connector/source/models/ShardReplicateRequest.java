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
