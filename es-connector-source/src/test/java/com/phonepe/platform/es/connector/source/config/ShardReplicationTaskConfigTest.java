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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ShardReplicationTaskConfigTest {

    private static final long DEFAULT_MAX_BATCH_SIZE = 32L * 1024 * 1024; // 32 MB
    private static final long DEFAULT_FRAGMENT_SIZE = 1024L * 1024;       // 1 MB
    private static final String DEFAULT_LARGE_TRANSLOG_INDEX = ".replication.large.translogs";

    @Test
    void testBuilderDefaults() {
        ShardReplicationTaskConfig config = ShardReplicationTaskConfig.builder().build();

        assertEquals(DEFAULT_MAX_BATCH_SIZE, config.getMaxBatchSizeInBytes(),
                "Default maxBatchSizeInBytes should be 32 MB");
        assertFalse(config.isPullBasedReplicationEnabled(),
                "pullBasedReplicationEnabled should default to false");
        assertEquals(DEFAULT_LARGE_TRANSLOG_INDEX, config.getLargeTranslogIndexName(),
                "Default largeTranslogIndexName should be set");

        TranslogBatchFragmentationConfig fragmentConfig = config.getTranslogBatchFragmentationConfig();
        assertNotNull(fragmentConfig);
        assertFalse(fragmentConfig.isEnabled(), "Fragmentation should be disabled by default");
        assertEquals(DEFAULT_FRAGMENT_SIZE, fragmentConfig.getMaxFragmentSizeInBytes(),
                "Default fragment size should be 1 MB");
    }

    @Test
    void testNoArgsConstructorDefaults() {
        ShardReplicationTaskConfig config = new ShardReplicationTaskConfig();

        assertEquals(DEFAULT_MAX_BATCH_SIZE, config.getMaxBatchSizeInBytes());
        assertNull(config.getPollConfig());
        assertNotNull(config.getTranslogBatchFragmentationConfig());
        assertFalse(config.getTranslogBatchFragmentationConfig().isEnabled());
        assertEquals(DEFAULT_FRAGMENT_SIZE, config.getTranslogBatchFragmentationConfig().getMaxFragmentSizeInBytes());
        assertFalse(config.isPullBasedReplicationEnabled());
        assertEquals(DEFAULT_LARGE_TRANSLOG_INDEX, config.getLargeTranslogIndexName());
        assertEquals(0, config.getPerPollRecordsFetchSize());
    }

    @Test
    void testBuilderWithAllFields() {
        PollConfig pollConfig = buildPollConfig(1000, 100);
        TranslogBatchFragmentationConfig fragmentConfig = new TranslogBatchFragmentationConfig(true, 512 * 1024);

        ShardReplicationTaskConfig config = ShardReplicationTaskConfig.builder()
                .maxBatchSizeInBytes(64L * 1024 * 1024)
                .perPollRecordsFetchSize(500)
                .pollConfig(pollConfig)
                .translogBatchFragmentationConfig(fragmentConfig)
                .pullBasedReplicationEnabled(true)
                .largeTranslogIndexName(".custom.large.translogs")
                .build();

        assertEquals(64L * 1024 * 1024, config.getMaxBatchSizeInBytes());
        assertEquals(500, config.getPerPollRecordsFetchSize());
        assertEquals(pollConfig, config.getPollConfig());
        assertEquals(fragmentConfig, config.getTranslogBatchFragmentationConfig());
        assertTrue(config.isPullBasedReplicationEnabled());
        assertEquals(".custom.large.translogs", config.getLargeTranslogIndexName());
    }

    @Test
    void testAllArgsConstructor() {
        PollConfig pollConfig = buildPollConfig(5000, 500);
        TranslogBatchFragmentationConfig fragmentConfig = new TranslogBatchFragmentationConfig(false, DEFAULT_FRAGMENT_SIZE);

        ShardReplicationTaskConfig config = new ShardReplicationTaskConfig(
                DEFAULT_MAX_BATCH_SIZE, 100, pollConfig, fragmentConfig, false, false, DEFAULT_LARGE_TRANSLOG_INDEX);

        assertEquals(DEFAULT_MAX_BATCH_SIZE, config.getMaxBatchSizeInBytes());
        assertEquals(100, config.getPerPollRecordsFetchSize());
        assertEquals(pollConfig, config.getPollConfig());
        assertEquals(fragmentConfig, config.getTranslogBatchFragmentationConfig());
        assertFalse(config.isPullBasedReplicationEnabled());
        assertEquals(DEFAULT_LARGE_TRANSLOG_INDEX, config.getLargeTranslogIndexName());
    }

    @ParameterizedTest(name = "maxBatchSizeInBytes = {0}")
    @ValueSource(longs = {1024L, 1024L * 1024, 32L * 1024 * 1024, 128L * 1024 * 1024})
    void testVariousBatchSizes(final long batchSize) {
        ShardReplicationTaskConfig config = ShardReplicationTaskConfig.builder()
                .maxBatchSizeInBytes(batchSize)
                .build();

        assertEquals(batchSize, config.getMaxBatchSizeInBytes());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("providePollConfigScenarios")
    void testVariousPollConfigs(final String testName, final PollConfig pollConfig,
                                final int perPollRecordsFetchSize) {
        ShardReplicationTaskConfig config = ShardReplicationTaskConfig.builder()
                .pollConfig(pollConfig)
                .perPollRecordsFetchSize(perPollRecordsFetchSize)
                .build();

        assertEquals(pollConfig, config.getPollConfig());
        assertEquals(perPollRecordsFetchSize, config.getPerPollRecordsFetchSize());
    }

    private static Stream<Arguments> providePollConfigScenarios() {
        return Stream.of(
                Arguments.of("Null poll config", null, 0),
                Arguments.of("Standard poll config",
                        buildPollConfig(5000, 500), 100),
                Arguments.of("High frequency poll config",
                        buildPollConfig(500, 50), 1000),
                Arguments.of("Low frequency poll config",
                        buildPollConfig(60000, 5000), 10)
        );
    }

    @Test
    void testMutationAfterCreation() {
        ShardReplicationTaskConfig config = ShardReplicationTaskConfig.builder().build();

        PollConfig newPollConfig = buildPollConfig(2000, 200);
        TranslogBatchFragmentationConfig newFragmentConfig = new TranslogBatchFragmentationConfig(true, 2 * 1024 * 1024);

        config.setMaxBatchSizeInBytes(16L * 1024 * 1024);
        config.setPerPollRecordsFetchSize(50);
        config.setPollConfig(newPollConfig);
        config.setTranslogBatchFragmentationConfig(newFragmentConfig);
        config.setPullBasedReplicationEnabled(true);
        config.setLargeTranslogIndexName(".custom.index");

        assertEquals(16L * 1024 * 1024, config.getMaxBatchSizeInBytes());
        assertEquals(50, config.getPerPollRecordsFetchSize());
        assertEquals(newPollConfig, config.getPollConfig());
        assertEquals(newFragmentConfig, config.getTranslogBatchFragmentationConfig());
        assertTrue(config.isPullBasedReplicationEnabled());
        assertEquals(".custom.index", config.getLargeTranslogIndexName());
    }

    @Test
    void testEqualsAndHashCode() {
        PollConfig poll = buildPollConfig(5000, 500);
        TranslogBatchFragmentationConfig frag = new TranslogBatchFragmentationConfig(false, DEFAULT_FRAGMENT_SIZE);

        ShardReplicationTaskConfig config1 = ShardReplicationTaskConfig.builder()
                .maxBatchSizeInBytes(DEFAULT_MAX_BATCH_SIZE)
                .perPollRecordsFetchSize(100)
                .pollConfig(poll)
                .translogBatchFragmentationConfig(frag)
                .pullBasedReplicationEnabled(false)
                .largeTranslogIndexName(DEFAULT_LARGE_TRANSLOG_INDEX)
                .build();

        ShardReplicationTaskConfig config2 = ShardReplicationTaskConfig.builder()
                .maxBatchSizeInBytes(DEFAULT_MAX_BATCH_SIZE)
                .perPollRecordsFetchSize(100)
                .pollConfig(poll)
                .translogBatchFragmentationConfig(frag)
                .pullBasedReplicationEnabled(false)
                .largeTranslogIndexName(DEFAULT_LARGE_TRANSLOG_INDEX)
                .build();

        ShardReplicationTaskConfig config3 = ShardReplicationTaskConfig.builder()
                .maxBatchSizeInBytes(64L * 1024 * 1024) // different
                .perPollRecordsFetchSize(100)
                .pollConfig(poll)
                .translogBatchFragmentationConfig(frag)
                .pullBasedReplicationEnabled(false)
                .largeTranslogIndexName(DEFAULT_LARGE_TRANSLOG_INDEX)
                .build();

        assertEquals(config1, config2);
        assertEquals(config1.hashCode(), config2.hashCode());
        assertNotEquals(config1, config3);
        assertNotEquals(config1.hashCode(), config3.hashCode());
    }

    @Test
    void testToString() {
        ShardReplicationTaskConfig config = ShardReplicationTaskConfig.builder()
                .maxBatchSizeInBytes(DEFAULT_MAX_BATCH_SIZE)
                .perPollRecordsFetchSize(100)
                .pollConfig(buildPollConfig(5000, 500))
                .build();

        String toString = config.toString();

        assertNotNull(toString);
        assertTrue(toString.contains("ShardReplicationTaskConfig"));
        assertTrue(toString.contains("maxBatchSizeInBytes"));
        assertTrue(toString.contains("perPollRecordsFetchSize"));
        assertTrue(toString.contains("100"));
    }

    private static PollConfig buildPollConfig(int minSleepMs, int jitterMs) {
        return FixedTimeWaitPollConfig.builder()
                .minSleepTimeInMs(minSleepMs)
                .jitterInMs(jitterMs)
                .build();
    }
}


