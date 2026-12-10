package com.phonepe.platform.es.replicator.models;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

@Value
@Builder
@Jacksonized
public class ShardId {
    String indexName;
    @JsonProperty("shardId")
    int id;

    public static ShardId of(String indexName, int shardId) {
        return ShardId.builder()
                .id(shardId)
                .indexName(indexName)
                .build();
    }
}
