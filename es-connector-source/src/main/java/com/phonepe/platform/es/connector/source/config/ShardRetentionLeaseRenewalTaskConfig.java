package com.phonepe.platform.es.connector.source.config;

import com.phonepe.plaftorm.es.replicator.commons.strategy.FixedTimeWaitPollConfig;
import com.phonepe.plaftorm.es.replicator.commons.strategy.PollConfig;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import jakarta.validation.Valid;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class ShardRetentionLeaseRenewalTaskConfig {
    @Valid
    private PollConfig pollConfig;

    private static final int DEFAULT_MIN_SLEEP_TIME_MS = 5 * 60 * 1000; // 5 mins

    public static ShardRetentionLeaseRenewalTaskConfig createDefault() {
        return ShardRetentionLeaseRenewalTaskConfig.builder()
                .pollConfig(FixedTimeWaitPollConfig.builder()
                        .minSleepTimeInMs(DEFAULT_MIN_SLEEP_TIME_MS)
                        .build())
                .build();
    }
}

