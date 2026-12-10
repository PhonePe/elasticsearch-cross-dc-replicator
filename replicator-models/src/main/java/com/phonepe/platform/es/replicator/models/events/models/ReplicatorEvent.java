package com.phonepe.platform.es.replicator.models.events.models;

import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import lombok.Builder;
import lombok.Data;

@Data
@Builder
public class ReplicatorEvent<T> {
    private EventType eventType;
    private T data;
    private ReplicatorClusterInfo clusterInfo;

    @Builder.Default
    private long generatedAtTimestamp = System.currentTimeMillis();
}
