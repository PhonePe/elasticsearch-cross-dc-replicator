package com.phonepe.platform.es.replicator.models.exceptions;

import lombok.experimental.UtilityClass;
import org.apache.commons.text.StringSubstitutor;

import java.util.Map;

@UtilityClass
public class ErrorUtils {

    public String message(ReplicatorErrorCode errorCode, Map<String, Object> context) {
        return String.format("Error [%d]: %s", errorCode.getCode(),
                             new StringSubstitutor(context).replace(errorCode.getMessage()));
    }
}
