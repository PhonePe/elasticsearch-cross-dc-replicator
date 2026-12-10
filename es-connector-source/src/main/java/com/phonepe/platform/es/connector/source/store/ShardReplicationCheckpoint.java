package com.phonepe.platform.es.connector.source.store;

import com.phonepe.platform.es.replicator.models.ShardId;
import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

@Value
@Builder
@Jacksonized
public class ShardReplicationCheckpoint {
    ShardId shardId;
    long sequence;
    long timestamp;
    long epoch;
}
