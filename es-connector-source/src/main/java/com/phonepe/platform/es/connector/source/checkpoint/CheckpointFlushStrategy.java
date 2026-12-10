package com.phonepe.platform.es.connector.source.checkpoint;

import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpoint;


public interface CheckpointFlushStrategy {
    boolean flush(ShardReplicationCheckpoint replicationCheckpoint);

    boolean forceFlush(ShardReplicationCheckpoint replicationCheckpoint);
}
