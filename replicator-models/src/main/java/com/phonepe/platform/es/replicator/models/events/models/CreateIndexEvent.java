package com.phonepe.platform.es.replicator.models.events.models;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import lombok.Builder;
import lombok.Data;

@Data
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class CreateIndexEvent {
    private EventType eventType;
    private String indexName;
    private String errorMessage;
    private EsIndexMetadata indexMetadata;
}
