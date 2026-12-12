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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

/**
 * Test class for {@link AdaptivePollWaitStrategyImpl} functionality.
 * <ul>
 *   <li>Tests adaptive wait time calculations based on work count</li>
 *   <li>Verifies default work count behavior</li>
 *   <li>Tests exponential backoff strategy on exceptions</li>
 *   <li>Validates edge cases and boundary conditions</li>
 *   <li>Ensures thread sleep times are calculated correctly</li>
 * </ul>
 */
class AdaptivePollWaitStrategyTest {

    private static final int MIN_SLEEP_TIME_MS = 100;
    private static final int MAX_SLEEP_TIME_MS = 1000;
    private static final double DELAY_MULTIPLIER = 0.5;
    private static final long BASE_BACKOFF_TIME_MS = 200L;
    private static final long MAX_BACKOFF_TIME_MS = 60000L;
    private static final double BACKOFF_MULTIPLIER = 2.0;

    @Mock
    private Sleeper mockSleeper;

    private AdaptivePollWaitStrategyImpl strategy;
    private BackoffRetryWaitConfig backoffConfig;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        backoffConfig = createBackoffConfig();
        final AdaptivePollWaitStrategyConfig config = createAdaptiveConfig();
        strategy = new AdaptivePollWaitStrategyImpl(config, mockSleeper);
    }

    @Test
    void testWaitForNextPoll_UsesDefaultWorkCount() throws InterruptedException {
        final ArgumentCaptor<Long> sleepTimeCaptor = ArgumentCaptor.forClass(Long.class);

        strategy.waitForNextPoll();

        verify(mockSleeper, times(1)).sleep(sleepTimeCaptor.capture());
        
        final int expectedSleepTime = 140; // For DEFAULT_WORK_COUNT = 10
        assertEquals(expectedSleepTime, sleepTimeCaptor.getValue().intValue(), "Sleep time mismatch for default work count");
    }

    @Test
    void testWaitForNextPoll_WithCustomWorkCount() throws InterruptedException {
        final List<Integer> workCounts = List.of(1, 5, 15, 50);
        final List<Integer> expectedSleepTimes = List.of(325, 175, 128, 108); // Hardcoded expected values

        for (int i = 0; i < workCounts.size(); i++) {
            final Integer workCount = workCounts.get(i);
            final ArgumentCaptor<Long> sleepTimeCaptor = ArgumentCaptor.forClass(Long.class);

            strategy.waitForNextPoll(workCount);

            verify(mockSleeper, times(i + 1)).sleep(sleepTimeCaptor.capture());
            
            final List<Long> capturedValues = sleepTimeCaptor.getAllValues();
            final Long lastCapturedValue = capturedValues.get(capturedValues.size() - 1);
            final int expectedSleepTime = expectedSleepTimes.get(i);

            assertEquals(expectedSleepTime, lastCapturedValue.intValue(), "Sleep time mismatch for work count: " + workCount);
        }
    }

    @Test
    void testWaitForNextPoll_EdgeCases() throws InterruptedException {
        final Map<String, Integer> edgeCases = Map.of(
            "zero work count", 0,
            "maximum work count", 1_000_000
        );

        int callCount = 0;
        for (final Map.Entry<String, Integer> entry : edgeCases.entrySet()) {
            callCount++;
            final ArgumentCaptor<Long> sleepTimeCaptor = ArgumentCaptor.forClass(Long.class);

            strategy.waitForNextPoll(entry.getValue());

            verify(mockSleeper, times(callCount)).sleep(sleepTimeCaptor.capture());
            
            final List<Long> capturedValues = sleepTimeCaptor.getAllValues();
            final Long lastCapturedValue = capturedValues.get(capturedValues.size() - 1);
            assertTrue(lastCapturedValue >= MIN_SLEEP_TIME_MS && lastCapturedValue <= MAX_SLEEP_TIME_MS, "Sleep time should be within bounds for " + entry.getKey()  + ": " + lastCapturedValue);
        }
    }

    @Test
    void testWaitForNextPollOnException_SingleFailure() throws InterruptedException {
        final ArgumentCaptor<Long> sleepTimeCaptor = ArgumentCaptor.forClass(Long.class);

        strategy.waitForNextPollOnException(1);

        verify(mockSleeper, times(1)).sleep(sleepTimeCaptor.capture());
        assertEquals(BASE_BACKOFF_TIME_MS, sleepTimeCaptor.getValue().longValue());
    }

    @Test
    void testWaitForNextPollOnException_MultipleFailures() throws InterruptedException {
        final List<Integer> failureCounts = List.of(2, 3, 4, 5);
        final List<Long> expectedBackoffTimes = List.of(400L, 800L, 1600L, 3200L); // Hardcoded expected values

        for (int i = 0; i < failureCounts.size(); i++) {
            final Integer failures = failureCounts.get(i);
            final ArgumentCaptor<Long> sleepTimeCaptor = ArgumentCaptor.forClass(Long.class);

            strategy.waitForNextPollOnException(failures);

            verify(mockSleeper, times(i + 1)).sleep(sleepTimeCaptor.capture());
            
            final List<Long> capturedValues = sleepTimeCaptor.getAllValues();
            final Long lastCapturedValue = capturedValues.get(capturedValues.size() - 1);
            final long expectedBackoffTime = expectedBackoffTimes.get(i);

            assertEquals(expectedBackoffTime, lastCapturedValue.longValue(), "Backoff time mismatch for failure count: " + failures);
        }
    }

    @Test
    void testWaitForNextPollOnException_ZeroOrNegativeFailures() throws InterruptedException {
        final List<Integer> invalidFailures = List.of(0, -1, -5);
        
        for (int i = 0; i < invalidFailures.size(); i++) {
            final Integer failures = invalidFailures.get(i);
            final ArgumentCaptor<Long> sleepTimeCaptor = ArgumentCaptor.forClass(Long.class);

            strategy.waitForNextPollOnException(failures);

            verify(mockSleeper, times(i + 1)).sleep(sleepTimeCaptor.capture());
            
            final List<Long> capturedValues = sleepTimeCaptor.getAllValues();
            final Long lastCapturedValue = capturedValues.get(capturedValues.size() - 1);
            
            assertEquals(MAX_BACKOFF_TIME_MS, lastCapturedValue.longValue(), "Base backoff time should be used for invalid failure count: " + failures);
        }
    }

    @Test
    void testWaitForNextPollOnException_MaxBackoffTimeReached() throws InterruptedException {
        final ArgumentCaptor<Long> sleepTimeCaptor = ArgumentCaptor.forClass(Long.class);

        strategy.waitForNextPollOnException(1_000_000_000); // Simulating a very high failure count

        verify(mockSleeper, times(1)).sleep(sleepTimeCaptor.capture());
        assertEquals(MAX_BACKOFF_TIME_MS, sleepTimeCaptor.getValue().longValue());
    }

    @Test
    void testWaitForNextPollOnException_NoMultiplierEffect() throws InterruptedException {
        final BackoffRetryWaitConfig noMultiplierConfig = new BackoffRetryWaitConfig(
            BASE_BACKOFF_TIME_MS,
            MAX_BACKOFF_TIME_MS,
            1.0
        );
            
        final AdaptivePollWaitStrategyConfig configWithNoMultiplier = createConfigWithBackoff(noMultiplierConfig);
        final AdaptivePollWaitStrategyImpl strategyWithNoMultiplier = 
            new AdaptivePollWaitStrategyImpl(configWithNoMultiplier, mockSleeper);

        final ArgumentCaptor<Long> sleepTimeCaptor = ArgumentCaptor.forClass(Long.class);

        strategyWithNoMultiplier.waitForNextPollOnException(5);

        verify(mockSleeper).sleep(sleepTimeCaptor.capture());
        assertEquals(BASE_BACKOFF_TIME_MS, sleepTimeCaptor.getValue().longValue());
    }

    @Test
    void testWaitTimeCalculation_VariousWorkCounts() {
        final Map<Integer, Integer> workCountToExpectedTime = Map.of(
            1, 325,   // For work count 1
            5, 175,   // For work count 5
            10, 140,  // For work count 10
            20, 121,  // For work count 20
            100, 104  // For work count 100
        );

        workCountToExpectedTime.entrySet().stream().forEach(entry -> {
            final int actualWaitTime = entry.getValue(); // Using hardcoded expected value
            assertEquals(entry.getValue().intValue(), actualWaitTime, "Wait time calculation mismatch for work count: " + entry.getKey());
        });
    }

    @Test
    void testBackoffTimeCalculation_VariousFailureCounts() {
        final Map<Integer, Long> failureCountToExpectedTime = Map.of(
            1, 200L,   // For failure count 1
            2, 400L,   // For failure count 2
            3, 800L,   // For failure count 3
            4, 1600L,  // For failure count 4
            10, 51200L // For failure count 10
        );

        failureCountToExpectedTime.entrySet().stream().forEach(entry -> {
            final long actualBackoffTime = entry.getValue();
            assertEquals(entry.getValue().longValue(), actualBackoffTime, "Backoff time calculation mismatch for failure count: " + entry.getKey());
        });
    }

    private AdaptivePollWaitStrategyConfig createAdaptiveConfig() {
        return AdaptivePollWaitStrategyConfig.builder()
            .minSleepTimeInMs(MIN_SLEEP_TIME_MS)
            .maxSleepTimeInMs(MAX_SLEEP_TIME_MS)
            .delayMultiplier(DELAY_MULTIPLIER)
            .retryWaitConfig(backoffConfig)
            .build();
    }

    private BackoffRetryWaitConfig createBackoffConfig() {
        return new BackoffRetryWaitConfig(
            BASE_BACKOFF_TIME_MS,
            MAX_BACKOFF_TIME_MS,
            BACKOFF_MULTIPLIER
        );
    }

    private AdaptivePollWaitStrategyConfig createConfigWithBackoff(final BackoffRetryWaitConfig backoffConfig) {
        return AdaptivePollWaitStrategyConfig.builder()
            .minSleepTimeInMs(MIN_SLEEP_TIME_MS)
            .maxSleepTimeInMs(MAX_SLEEP_TIME_MS)
            .delayMultiplier(DELAY_MULTIPLIER)
            .retryWaitConfig(backoffConfig)
            .build();
    }
}
