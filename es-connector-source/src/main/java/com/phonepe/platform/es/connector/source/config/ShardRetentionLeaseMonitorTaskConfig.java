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
