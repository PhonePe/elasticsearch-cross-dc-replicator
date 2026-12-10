package com.phonepe.platform.es.connector.source.checkpoint.impl;

import com.phonepe.platform.es.connector.source.checkpoint.CheckpointFlushStrategy;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpoint;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpointStore;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class FlushAlwaysStrategy implements CheckpointFlushStrategy {
    private final ShardReplicationCheckpointStore shardReplicationCheckpointStore;

    public FlushAlwaysStrategy(final ShardReplicationCheckpointStore shardReplicationCheckpointStore) {
        this.shardReplicationCheckpointStore = shardReplicationCheckpointStore;
    }

    @Override
    public boolean flush(final ShardReplicationCheckpoint replicationCheckpoint) {
        return shardReplicationCheckpointStore.saveCheckpoint(replicationCheckpoint);
    }

    @Override
    public boolean forceFlush(final ShardReplicationCheckpoint replicationCheckpoint) {
        return flush(replicationCheckpoint);
    }
}
