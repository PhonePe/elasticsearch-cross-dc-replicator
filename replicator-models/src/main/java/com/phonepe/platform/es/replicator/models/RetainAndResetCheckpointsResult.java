package com.phonepe.platform.es.replicator.models;

import com.phonepe.platform.es.replicator.models.checkpoint.IndexReplicationCheckpointsResetResponse;
import com.phonepe.platform.es.replicator.models.leases.ShardLeaseApplyResult;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Value;

import java.util.List;

@Value
@AllArgsConstructor
@Builder
public class RetainAndResetCheckpointsResult {
    boolean success;
    String failedReason;
    List<ShardLeaseApplyResult> failedDueToRetentionLeaseFailure;
    List<ShardLeaseApplyResult> failedDueToReplicationCheckpointResetFailure;
    List<ShardLeaseApplyResult> leaseApplyResponses;
    List<IndexReplicationCheckpointsResetResponse> replicationCheckpointsResetResponses;
}
