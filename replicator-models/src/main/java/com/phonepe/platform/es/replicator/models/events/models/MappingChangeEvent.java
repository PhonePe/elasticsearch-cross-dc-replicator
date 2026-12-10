package com.phonepe.platform.es.replicator.models.events.models;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Builder;
import lombok.Data;

@Data
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class MappingChangeEvent {
    private String indexName;
    private String clusterName;
    private long oldMappingVersion;
    private long newMappingVersion;
    private String errorMessage;

}
