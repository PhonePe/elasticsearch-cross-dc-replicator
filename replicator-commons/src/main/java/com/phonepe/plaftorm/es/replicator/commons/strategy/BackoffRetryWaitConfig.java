/*
 *  Copyright (c) 2024 Original Author(s), PhonePe India Pvt. Ltd.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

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
