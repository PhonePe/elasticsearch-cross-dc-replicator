package com.phonepe.platform.es.connector.sink.processors.translog;

import com.phonepe.platform.es.replicator.models.ErrorCode;
import lombok.Builder;
import lombok.Value;

@Value
@Builder
public class TranslogChangeProcessResult {
    boolean success;

    String errorMessage;

    ErrorCode errorCode;

    long lastSuccessfulSequence;
}
