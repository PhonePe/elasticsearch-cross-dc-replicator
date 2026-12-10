package com.phonepe.platform.es.connector.source.models;

import com.phonepe.platform.es.replicator.models.ShardId;
import lombok.Builder;
import lombok.Value;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

@Value
@Builder
public class ShardAssignment {

    @NotNull
    ShardId shardId;

    @NotBlank
    String workerId;
}

