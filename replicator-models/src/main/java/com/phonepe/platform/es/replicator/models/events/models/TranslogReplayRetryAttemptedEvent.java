package com.phonepe.platform.es.replicator.models.events.models;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.phonepe.platform.es.replicator.models.ErrorCode;
import lombok.Builder;
import lombok.Data;

@Data
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class TranslogReplayRetryAttemptedEvent {

    private String errorMessage;

    private ErrorCode errorCode;

    private long lastSuccessfulSequence;
}
