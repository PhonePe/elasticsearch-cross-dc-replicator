package com.phonepe.platform.es.connector.source.models;

import com.phonepe.platform.es.replicator.models.ShardId;
import lombok.Builder;
import lombok.Value;

import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;

@Value
@Builder
public class ShardAssignment {

    @NotNull
    ShardId shardId;

    @NotBlank
    String workerId;
}

