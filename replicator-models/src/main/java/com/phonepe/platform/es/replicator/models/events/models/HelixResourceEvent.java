package com.phonepe.platform.es.replicator.models.events.models;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Builder;
import lombok.Data;

@Data
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class HelixResourceEvent {
    private EventType eventType;
    private String workerId;
    private String indexName;
    private Integer numShards;
    private String message;
}

