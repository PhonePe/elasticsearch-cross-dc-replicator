package com.phonepe.platform.es.replicator.models.events.models;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Builder;
import lombok.Data;

@Data
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class ShardChangesPolledEvent {
    private String shardID;
    private long startSequence;
    private long endSequence;
    private int size;
    private String errorMessage;
}
