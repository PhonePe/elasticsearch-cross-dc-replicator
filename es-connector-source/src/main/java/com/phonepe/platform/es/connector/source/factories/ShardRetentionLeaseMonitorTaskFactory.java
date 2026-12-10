package com.phonepe.platform.es.connector.source.factories;

import com.phonepe.platform.es.connector.source.models.ShardReplicateRequest;
import com.phonepe.platform.es.connector.source.tasks.ShardRetentionLeaseMonitorTask;

public interface ShardRetentionLeaseMonitorTaskFactory {
    ShardRetentionLeaseMonitorTask create(ShardReplicateRequest shardReplicateRequest, long epoch);
}
