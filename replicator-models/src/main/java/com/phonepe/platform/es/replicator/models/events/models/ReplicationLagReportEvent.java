package com.phonepe.platform.es.replicator.models.events.models;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Builder;
import lombok.Data;

@Data
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class ReplicationLagReportEvent {
    private String indexName;
    private int delayedShardCount;
    private long maxReplicationDelayMillis;
}
