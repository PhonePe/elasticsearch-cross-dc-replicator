package com.phonepe.platform.es.connector.source.store;

import com.phonepe.platform.es.replicator.models.ShardId;
import java.util.Optional;

public interface ShardReplicationCheckpointStore {
    boolean saveCheckpoint(ShardReplicationCheckpoint checkpoint);

    Optional<ShardReplicationCheckpoint> getCheckpoint(ShardId shardId);

    Optional<ZKCheckpoints> getAllZKCheckpoints();

    long incrementEpoch(ShardId shardId);
}
