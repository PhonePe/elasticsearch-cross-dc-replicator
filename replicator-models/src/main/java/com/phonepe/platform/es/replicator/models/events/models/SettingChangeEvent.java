package com.phonepe.platform.es.replicator.models.events.models;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Builder;
import lombok.Data;

import java.util.Map;

@Data
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class SettingChangeEvent {
    String indexName;
    String clusterName;
    Map<String, Object> delta;
    private String errorMessage;
}
