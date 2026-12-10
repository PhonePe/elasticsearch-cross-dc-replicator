package com.phonepe.platform.es.connector.sink.config;

import lombok.Builder;
import lombok.NonNull;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;
import org.elasticsearch.action.support.WriteRequest;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;

@Value
@Builder
@Jacksonized
public class TranslogChangesStreamProcessorConfig {
    @Valid
    @NotNull
    @NonNull
    TranslogChangeRetryConfig retryConfig;

    @Builder.Default
    TranslogChangesReplayConfig replayConfig = new TranslogChangesReplayConfig(WriteRequest.RefreshPolicy.NONE);

    @Value
    @Jacksonized
    @Builder
    public static class TranslogChangeRetryConfig {
        int delayInSecs;

        int maxRetries;
    }


    @Value
    @Builder
    @Jacksonized
    public static class TranslogChangesReplayConfig {
        @Builder.Default
        WriteRequest.RefreshPolicy refreshPolicy = WriteRequest.RefreshPolicy.NONE;
    }
}
