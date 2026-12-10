package com.phonepe.platform.es.replicator.models.events.models;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Builder;
import lombok.Data;

@Data
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class StaleShardLeaseDetectedEvent {
    private String shardID;
    private EventType eventType;
    private String nodeID;
    private long leaseAge;
    private long currentLocalCheckpoint;
    private long currentRetainingSeqNo;
}
