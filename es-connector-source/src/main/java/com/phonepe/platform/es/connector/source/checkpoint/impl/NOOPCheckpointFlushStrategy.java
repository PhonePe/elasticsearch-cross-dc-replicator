package com.phonepe.platform.es.connector.source.checkpoint.impl;

import com.phonepe.platform.es.connector.source.checkpoint.CheckpointFlushStrategy;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpoint;

public class NOOPCheckpointFlushStrategy implements CheckpointFlushStrategy {
    @Override
    public boolean flush(final ShardReplicationCheckpoint replicationCheckpoint) {
        // nothing to be done here
        return true;
    }

    @Override
    public boolean forceFlush(final ShardReplicationCheckpoint replicationCheckpoint) {
        return true;
    }
}
