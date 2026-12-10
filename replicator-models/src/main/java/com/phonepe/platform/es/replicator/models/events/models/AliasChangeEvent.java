package com.phonepe.platform.es.replicator.models.events.models;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.phonepe.platform.es.replicator.models.EsAliasMetadata;
import lombok.Builder;
import lombok.Data;

@Data
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class AliasChangeEvent {
    private String indexName;
    private String clusterName;
    private EsAliasMetadata esAliasMetadata;
    private String errorMessage;
}
