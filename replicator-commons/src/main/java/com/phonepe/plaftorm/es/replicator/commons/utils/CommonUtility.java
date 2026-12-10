package com.phonepe.plaftorm.es.replicator.commons.utils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;

public interface CommonUtility {
    String INDEX_REPLICATION_ROLE = "index.replication.role";
    String INDEX_REPLICATION_ENABLED = "index.replication.enabled";

    static Map<String, Object> getSettings(ObjectMapper objectMapper,
                                           String settings) throws JsonProcessingException {
        return  objectMapper.readValue(settings, new TypeReference<>() {});
    }

}
