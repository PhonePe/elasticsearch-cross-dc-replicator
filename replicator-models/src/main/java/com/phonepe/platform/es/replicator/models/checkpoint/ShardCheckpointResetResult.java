package com.phonepe.platform.es.replicator.models.checkpoint;

import lombok.Builder;
import lombok.Value;

@Value
@Builder
public class ShardCheckpointResetResult {
    int shardId;

    boolean status;
}
