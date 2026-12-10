package com.phonepe.platform.es.connector.sink.config;

import lombok.Builder;
import lombok.NonNull;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;

@Value
@Builder
@Jacksonized
public class IndexCreationCommandConfig {
    @Valid
    @NotNull
    @NonNull
    RetryConfig retryConfig;

    @Value
    @Jacksonized
    @Builder
    public static class RetryConfig {
        int delayInSecs;

        int maxRetries;

        int jitterInSecs;
    }
}
