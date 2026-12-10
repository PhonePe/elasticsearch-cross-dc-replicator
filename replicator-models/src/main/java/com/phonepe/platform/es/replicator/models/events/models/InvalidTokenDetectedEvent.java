package com.phonepe.platform.es.replicator.models.events.models;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Builder;
import lombok.Data;

@Data
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class InvalidTokenDetectedEvent {
    private String translogDocumentId;
    private String clusterName;
    private String errorMessage;
}
