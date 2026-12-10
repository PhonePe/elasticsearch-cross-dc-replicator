package com.phonepe.platform.es.connector.source.factories;

import com.phonepe.platform.es.connector.source.models.ShardReplicateRequest;
import com.phonepe.platform.es.connector.source.tasks.ShardRetentionLeaseRenewalTask;

public interface ShardRetentionLeaseRenewalTaskFactory {
    ShardRetentionLeaseRenewalTask create(ShardReplicateRequest request, long epoch);
}
