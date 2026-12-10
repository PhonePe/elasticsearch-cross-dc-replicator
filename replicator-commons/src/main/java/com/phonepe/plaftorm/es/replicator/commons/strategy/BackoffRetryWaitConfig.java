package com.phonepe.plaftorm.es.replicator.commons.strategy;

import com.fasterxml.jackson.annotation.JsonIgnore;
import java.time.Duration;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class BackoffRetryWaitConfig {

    private static final long DEFAULT_BASE_BACKOFF_TIME_MS = 200L;
    private static final long DEFAULT_MAX_BACKOFF_TIME_MS = Duration.ofMinutes(10)
            .toMillis();
    private static final double DEFAULT_BACKOFF_MULTIPLIER = 2.0;

    @Min(value = 1, message = "Base backoff time must be positive")
    private long baseBackoffTimeInMillis = DEFAULT_BASE_BACKOFF_TIME_MS;

    @Max(value = 86_400_000L, message = "Max backoff time must be less than 1 day.")
    private long maxBackoffTimeInMillis = DEFAULT_MAX_BACKOFF_TIME_MS;

    @Min(value = 1, message = "Backoff multiplier must be equal or greater than 1.0")
    private double backoffMultiplier = DEFAULT_BACKOFF_MULTIPLIER;

    @JsonIgnore
    @AssertTrue(message = "maxBackoffTime must be greater than or equal to baseBackoffTime")
    private boolean isBackoffTimeValid() {
        return maxBackoffTimeInMillis >= baseBackoffTimeInMillis;
    }
}
