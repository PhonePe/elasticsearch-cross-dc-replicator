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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class ShardRetentionLeaseMonitorTaskConfigTest {

    @ParameterizedTest(name = "{0}")
    @MethodSource("provideConstructorScenarios")
    void testConfigConstruction(final String testName, final ShardRetentionLeaseMonitorTaskConfig config,
                                final PollConfig expectedPollConfig, final int expectedThreshold) {
        // Assert
        assertNotNull(config);
        assertEquals(expectedPollConfig, config.getPollConfig());
        assertEquals(expectedThreshold, config.getAlertThresholdInMinutes());
    }

    private static Stream<Arguments> provideConstructorScenarios() {
        final PollConfig pollConfig1 = FixedTimeWaitPollConfig.builder()
                .minSleepTimeInMs(30000)
                .jitterInMs(1000)
                .build();

        final PollConfig pollConfig2 = FixedTimeWaitPollConfig.builder()
                .minSleepTimeInMs(60000)
                .jitterInMs(2000)
                .build();

        return Stream.of(
                Arguments.of(
                        "Builder with all fields",
                        ShardRetentionLeaseMonitorTaskConfig.builder()
                                .pollConfig(pollConfig1)
                                .alertThresholdInMinutes(10)
                                .build(),
                        pollConfig1,
                        10
                ),
                Arguments.of(
                        "No-args constructor",
                        new ShardRetentionLeaseMonitorTaskConfig(),
                        null,
                        0
                ),
                Arguments.of(
                        "All-args constructor",
                        new ShardRetentionLeaseMonitorTaskConfig(pollConfig2, 15),
                        pollConfig2,
                        15
                ),
                Arguments.of(
                        "Builder with partial fields (only threshold)",
                        ShardRetentionLeaseMonitorTaskConfig.builder()
                                .alertThresholdInMinutes(15)
                                .build(),
                        null,
                        15
                )
        );
    }

    @Test
    void testEqualsAndHashCode() {
        // Arrange
        final PollConfig pollConfig1 = FixedTimeWaitPollConfig.builder()
                .minSleepTimeInMs(30000)
                .jitterInMs(1000)
                .build();
        final PollConfig pollConfig2 = FixedTimeWaitPollConfig.builder()
                .minSleepTimeInMs(30000)
                .jitterInMs(1000)
                .build();

        final ShardRetentionLeaseMonitorTaskConfig config1 = ShardRetentionLeaseMonitorTaskConfig.builder()
                .pollConfig(pollConfig1)
                .alertThresholdInMinutes(10)
                .build();

        final ShardRetentionLeaseMonitorTaskConfig config2 = ShardRetentionLeaseMonitorTaskConfig.builder()
                .pollConfig(pollConfig2)
                .alertThresholdInMinutes(10)
                .build();

        final ShardRetentionLeaseMonitorTaskConfig config3 = ShardRetentionLeaseMonitorTaskConfig.builder()
                .pollConfig(pollConfig1)
                .alertThresholdInMinutes(20)
                .build();

        // Assert
        assertEquals(config1, config2);
        assertEquals(config1.hashCode(), config2.hashCode());
        assertNotEquals(config1, config3);
        assertNotEquals(config1.hashCode(), config3.hashCode());
    }

    @Test
    void testToString() {
        // Arrange
        final PollConfig pollConfig = FixedTimeWaitPollConfig.builder()
                .minSleepTimeInMs(30000)
                .jitterInMs(1000)
                .build();

        final ShardRetentionLeaseMonitorTaskConfig config = ShardRetentionLeaseMonitorTaskConfig.builder()
                .pollConfig(pollConfig)
                .alertThresholdInMinutes(10)
                .build();

        // Act
        final String toString = config.toString();

        // Assert
        assertNotNull(toString);
        assertTrue(toString.contains("ShardRetentionLeaseMonitorTaskConfig"));
        assertTrue(toString.contains("pollConfig"));
        assertTrue(toString.contains("alertThresholdInMinutes"));
        assertTrue(toString.contains("10"));
    }

    @ParameterizedTest(name = "Alert threshold = {0}")
    @ValueSource(ints = {0, -5, 10, 100, Integer.MAX_VALUE})
    void testVariousAlertThresholds(final int threshold) {
        // Arrange
        final PollConfig pollConfig = FixedTimeWaitPollConfig.builder()
                .minSleepTimeInMs(30000)
                .jitterInMs(1000)
                .build();

        // Act
        final ShardRetentionLeaseMonitorTaskConfig config = ShardRetentionLeaseMonitorTaskConfig.builder()
                .pollConfig(pollConfig)
                .alertThresholdInMinutes(threshold)
                .build();

        // Assert
        assertNotNull(config);
        assertEquals(threshold, config.getAlertThresholdInMinutes());
        assertEquals(pollConfig, config.getPollConfig());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("providePollConfigScenarios")
    void testVariousPollConfigs(final String testName, final PollConfig pollConfig, final int threshold) {
        // Act
        final ShardRetentionLeaseMonitorTaskConfig config = ShardRetentionLeaseMonitorTaskConfig.builder()
                .pollConfig(pollConfig)
                .alertThresholdInMinutes(threshold)
                .build();

        // Assert
        assertNotNull(config);
        assertEquals(pollConfig, config.getPollConfig());
        assertEquals(threshold, config.getAlertThresholdInMinutes());
    }

    private static Stream<Arguments> providePollConfigScenarios() {
        return Stream.of(
                Arguments.of(
                        "Null poll config with threshold",
                        null,
                        10
                ),
                Arguments.of(
                        "Standard poll config",
                        FixedTimeWaitPollConfig.builder().minSleepTimeInMs(30000).jitterInMs(1000).build(),
                        10
                ),
                Arguments.of(
                        "High frequency poll config",
                        FixedTimeWaitPollConfig.builder().minSleepTimeInMs(1000).jitterInMs(100).build(),
                        5
                ),
                Arguments.of(
                        "Low frequency poll config",
                        FixedTimeWaitPollConfig.builder().minSleepTimeInMs(300000).jitterInMs(10000).build(),
                        30
                )
        );
    }

    @Test
    void testModifyConfigAfterCreation() {
        // Arrange
        final PollConfig pollConfig1 = FixedTimeWaitPollConfig.builder()
                .minSleepTimeInMs(30000)
                .jitterInMs(1000)
                .build();

        final ShardRetentionLeaseMonitorTaskConfig config = ShardRetentionLeaseMonitorTaskConfig.builder()
                .pollConfig(pollConfig1)
                .alertThresholdInMinutes(10)
                .build();

        // Act - Modify after creation
        final PollConfig pollConfig2 = FixedTimeWaitPollConfig.builder()
                .minSleepTimeInMs(60000)
                .jitterInMs(2000)
                .build();
        config.setPollConfig(pollConfig2);
        config.setAlertThresholdInMinutes(20);

        // Assert
        assertEquals(pollConfig2, config.getPollConfig());
        assertEquals(20, config.getAlertThresholdInMinutes());
    }
}

