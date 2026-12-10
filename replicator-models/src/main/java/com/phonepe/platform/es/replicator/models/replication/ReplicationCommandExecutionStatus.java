package com.phonepe.platform.es.replicator.models.replication;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Value;

@Value
@AllArgsConstructor
@Builder
public class ReplicationCommandExecutionStatus {
    boolean accepted;
}
