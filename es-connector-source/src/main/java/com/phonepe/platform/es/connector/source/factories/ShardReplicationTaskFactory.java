package com.phonepe.platform.es.connector.source.factories;

import com.phonepe.platform.es.connector.source.models.ShardReplicateRequest;
import com.phonepe.platform.es.connector.source.tasks.ShardReplicationTask;

public interface ShardReplicationTaskFactory {
    ShardReplicationTask create(ShardReplicateRequest request);
}
