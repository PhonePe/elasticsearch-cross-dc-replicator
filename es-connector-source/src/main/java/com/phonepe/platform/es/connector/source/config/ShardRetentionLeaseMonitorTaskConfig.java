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
public class ShardRetentionLeaseMonitorTaskConfig {
    @Valid
    private PollConfig pollConfig;

    private int alertThresholdInMinutes;

    // controls how often staleness/missing events are sent
    private static final int DEFAULT_MIN_SLEEP_TIME_MS = 5 * 60 * 1000; // 5 mins
    // threshold for lease age to trigger alerts
    private static final int DEFAULT_ALERT_THRESHOLD_IN_MINUTES = 6; // 6 mins

    public static ShardRetentionLeaseMonitorTaskConfig createDefaultLeaseMonitorConfigs() {
        return ShardRetentionLeaseMonitorTaskConfig.builder()
                .alertThresholdInMinutes(DEFAULT_ALERT_THRESHOLD_IN_MINUTES)
                .pollConfig(FixedTimeWaitPollConfig.builder()
                        .minSleepTimeInMs(DEFAULT_MIN_SLEEP_TIME_MS)
                        .build())
                .build();
    }
}
