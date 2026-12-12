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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

/**
 * Test class for {@link FixedTimeWaitStrategy} functionality.
 * <ul>
 *   <li>Tests fixed wait time with jitter functionality</li>
 *   <li>Verifies that all wait methods behave identically</li>
 *   <li>Tests random jitter behavior</li>
 *   <li>Validates edge cases and boundary conditions</li>
 *   <li>Ensures thread sleep times are calculated correctly</li>
 * </ul>
 */
class FixedTimeWaitStrategyTest {

    private static final int MIN_SLEEP_TIME_MS = 1000;  // Significantly larger than jitter
    private static final int JITTER_TIME_MS = 50;       // Small jitter compared to min sleep time

    @Mock
    private Sleeper mockSleeper;

    private FixedTimeWaitStrategy strategy;
    private FixedTimeWaitPollConfig config;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        config = createFixedTimeConfig();
        strategy = new FixedTimeWaitStrategy(config, mockSleeper);
    }

    @Test
    void testWaitForNextPoll_WithJitter() throws InterruptedException {
        final ArgumentCaptor<Long> sleepTimeCaptor = ArgumentCaptor.forClass(Long.class);

        strategy.waitForNextPoll();

        verify(mockSleeper, times(1)).sleep(sleepTimeCaptor.capture());
        final long actualSleepTime = sleepTimeCaptor.getValue().longValue();
        
        // Verify sleep time is within expected range: [minSleepTime, minSleepTime + jitter)
        assertTrue(actualSleepTime >= MIN_SLEEP_TIME_MS, "Sleep time should be at least minimum sleep time");
        assertTrue(actualSleepTime < MIN_SLEEP_TIME_MS + JITTER_TIME_MS, "Sleep time should be less than minimum + jitter");
    }

    @Test
    void testWaitForNextPoll_WithZeroJitter() throws InterruptedException {
        final FixedTimeWaitPollConfig zeroJitterConfig = FixedTimeWaitPollConfig.builder()
                .minSleepTimeInMs(MIN_SLEEP_TIME_MS)
                .jitterInMs(0)
                .build();
        final FixedTimeWaitStrategy zeroJitterStrategy = new FixedTimeWaitStrategy(zeroJitterConfig, mockSleeper);

        final ArgumentCaptor<Long> sleepTimeCaptor = ArgumentCaptor.forClass(Long.class);

        zeroJitterStrategy.waitForNextPoll();

        verify(mockSleeper, times(1)).sleep(sleepTimeCaptor.capture());
        assertEquals(MIN_SLEEP_TIME_MS, sleepTimeCaptor.getValue().longValue(), "With zero jitter, sleep time should exactly equal min sleep time");
    }

    @Test
    void testWaitForNextPoll_WithCustomWorkCount() throws InterruptedException {
        final List<Integer> workCounts = List.of(1, 5, 10, 50, 100);

        for (int i = 0; i < workCounts.size(); i++) {
            final Integer workCount = workCounts.get(i);
            final ArgumentCaptor<Long> sleepTimeCaptor = ArgumentCaptor.forClass(Long.class);

            strategy.waitForNextPoll(workCount);

            verify(mockSleeper, times(i + 1)).sleep(sleepTimeCaptor.capture());

            final List<Long> capturedValues = sleepTimeCaptor.getAllValues();
            final Long lastCapturedValue = capturedValues.get(capturedValues.size() - 1);

            // Verify sleep time is within expected range regardless of work count
            assertTrue(lastCapturedValue >= MIN_SLEEP_TIME_MS, "Sleep time should be at least minimum for work count: " + workCount);
            assertTrue(lastCapturedValue < MIN_SLEEP_TIME_MS + JITTER_TIME_MS, "Sleep time should be less than minimum + jitter for work count: " + workCount);
        }
    }

    @Test
    void testWaitForNextPollOnException_IgnoresFailureCount() throws InterruptedException {
        final List<Integer> failureCounts = List.of(1, 2, 5, 10, 100);

        for (int i = 0; i < failureCounts.size(); i++) {
            final Integer failures = failureCounts.get(i);
            final ArgumentCaptor<Long> sleepTimeCaptor = ArgumentCaptor.forClass(Long.class);

            strategy.waitForNextPollOnException(failures);

            verify(mockSleeper, times(i + 1)).sleep(sleepTimeCaptor.capture());

            final List<Long> capturedValues = sleepTimeCaptor.getAllValues();
            final Long lastCapturedValue = capturedValues.get(capturedValues.size() - 1);

            // Verify sleep time is within expected range regardless of failure count
            assertTrue(lastCapturedValue >= MIN_SLEEP_TIME_MS, "Sleep time should be at least minimum for failure count: " + failures);
            assertTrue(lastCapturedValue < MIN_SLEEP_TIME_MS + JITTER_TIME_MS, "Sleep time should be less than minimum + jitter for failure count: " + failures);
        }
    }

    @Test
    void testWaitForNextPollOnException_WithZeroOrNegativeFailures() throws InterruptedException {
        final List<Integer> invalidFailures = List.of(0, -1, -5);

        for (int i = 0; i < invalidFailures.size(); i++) {
            final Integer failures = invalidFailures.get(i);
            final ArgumentCaptor<Long> sleepTimeCaptor = ArgumentCaptor.forClass(Long.class);

            strategy.waitForNextPollOnException(failures);

            verify(mockSleeper, times(i + 1)).sleep(sleepTimeCaptor.capture());

            final List<Long> capturedValues = sleepTimeCaptor.getAllValues();
            final Long lastCapturedValue = capturedValues.get(capturedValues.size() - 1);

            // Verify sleep time is within expected range even for invalid failure counts
            assertTrue(lastCapturedValue >= MIN_SLEEP_TIME_MS, "Sleep time should be at least minimum for invalid failure count: " + failures);
            assertTrue(lastCapturedValue < MIN_SLEEP_TIME_MS + JITTER_TIME_MS, "Sleep time should be less than minimum + jitter for invalid failure count: " + failures);
        }
    }

    @Test
    void testAllWaitMethods_BehaveIdentically() throws InterruptedException {
        final ArgumentCaptor<Long> sleepTimeCaptor = ArgumentCaptor.forClass(Long.class);

        // Call all three wait methods
        strategy.waitForNextPoll();
        strategy.waitForNextPoll(10);
        strategy.waitForNextPollOnException(3);

        verify(mockSleeper, times(3)).sleep(sleepTimeCaptor.capture());

        final List<Long> capturedValues = sleepTimeCaptor.getAllValues();

        // Verify all three calls used sleep times within the expected range
        for (int i = 0; i < capturedValues.size(); i++) {
            final long sleepTime = capturedValues.get(i);
            assertTrue(sleepTime >= MIN_SLEEP_TIME_MS, "All wait methods should use sleep time >= minimum, call " + (i + 1));
            assertTrue(sleepTime < MIN_SLEEP_TIME_MS + JITTER_TIME_MS, "All wait methods should use sleep time < minimum + jitter, call " + (i + 1));
        }
    }

    @Test
    void testJitterRange_VariousConfigurations() throws InterruptedException {
        // Test different jitter configurations to ensure they work within expected ranges
        final List<Integer> jitterValues = List.of(10, 25, 100);
        
        for (int i = 0; i < jitterValues.size(); i++) {
            int jitterValue = jitterValues.get(i);
            final FixedTimeWaitPollConfig testConfig = FixedTimeWaitPollConfig.builder()
                    .minSleepTimeInMs(MIN_SLEEP_TIME_MS)
                    .jitterInMs(jitterValue)
                    .build();
            final FixedTimeWaitStrategy testStrategy = new FixedTimeWaitStrategy(testConfig, mockSleeper);
            
            final ArgumentCaptor<Long> sleepTimeCaptor = ArgumentCaptor.forClass(Long.class);

            testStrategy.waitForNextPoll();

            verify(mockSleeper, times(i + 1)).sleep(sleepTimeCaptor.capture());
            final List<Long> capturedValues = sleepTimeCaptor.getAllValues();
            final long actualSleepTime = capturedValues.get(capturedValues.size() - 1);

            assertTrue(actualSleepTime >= MIN_SLEEP_TIME_MS, "Sleep time should be at least minimum for jitter: " + jitterValue);
            assertTrue(actualSleepTime < MIN_SLEEP_TIME_MS + jitterValue, "Sleep time should be less than minimum + jitter for jitter: " + jitterValue);
        }
    }

    @Test
    void testWaitTime_EdgeCases() throws InterruptedException {
        // Test with very large values
        final FixedTimeWaitPollConfig largeValueConfig = FixedTimeWaitPollConfig.builder()
                .minSleepTimeInMs(10000)
                .jitterInMs(5000)
                .build();
        final FixedTimeWaitStrategy largeValueStrategy = new FixedTimeWaitStrategy(largeValueConfig, mockSleeper);

        final ArgumentCaptor<Long> sleepTimeCaptor = ArgumentCaptor.forClass(Long.class);

        largeValueStrategy.waitForNextPoll();

        verify(mockSleeper).sleep(sleepTimeCaptor.capture());
        final long actualSleepTime = sleepTimeCaptor.getValue();
        
        assertTrue(actualSleepTime >= 10000L, "Large value sleep time should be at least 10000ms");
        assertTrue(actualSleepTime < 15000L, "Large value sleep time should be less than 15000ms");
    }

    @Test
    void testWaitTime_MinimumValues() throws InterruptedException {
        // Test with minimum values
        final FixedTimeWaitPollConfig minValueConfig = FixedTimeWaitPollConfig.builder()
                .minSleepTimeInMs(1)
                .jitterInMs(1)
                .build();
        final FixedTimeWaitStrategy minValueStrategy = new FixedTimeWaitStrategy(minValueConfig, mockSleeper);

        final ArgumentCaptor<Long> sleepTimeCaptor = ArgumentCaptor.forClass(Long.class);

        minValueStrategy.waitForNextPoll();

        verify(mockSleeper).sleep(sleepTimeCaptor.capture());
        final long actualSleepTime = sleepTimeCaptor.getValue();
        
        assertTrue(actualSleepTime >= 1L, "Minimum value sleep time should be at least 1ms");
        assertTrue(actualSleepTime < 2L, "Minimum value sleep time should be less than 2ms");
    }

    @Test
    void testRandomBehavior_MultipleCalls() throws InterruptedException {
        // Test that multiple calls can produce different sleep times due to randomness
        final ArgumentCaptor<Long> sleepTimeCaptor = ArgumentCaptor.forClass(Long.class);
        final int numberOfCalls = 10;
        
        // Make multiple calls
        for (int i = 0; i < numberOfCalls; i++) {
            strategy.waitForNextPoll();
        }
        
        verify(mockSleeper, times(numberOfCalls)).sleep(sleepTimeCaptor.capture());
        final List<Long> capturedValues = sleepTimeCaptor.getAllValues();
        
        // Verify all values are within expected range
        for (Long sleepTime : capturedValues) {
            assertTrue(sleepTime >= MIN_SLEEP_TIME_MS, "Sleep time should be at least minimum");
            assertTrue(sleepTime < MIN_SLEEP_TIME_MS + JITTER_TIME_MS, "Sleep time should be less than minimum + jitter");
        }
        
        // Verify that not all sleep values are the same (demonstrating randomness)
        final long distinctValueCount = capturedValues.stream()
                .distinct()
                .count();

        assertTrue(distinctValueCount > 1, "Sleep values should not all be the same due to random jitter");
    }


    private FixedTimeWaitPollConfig createFixedTimeConfig() {
        return FixedTimeWaitPollConfig.builder()
                .minSleepTimeInMs(MIN_SLEEP_TIME_MS)
                .jitterInMs(JITTER_TIME_MS)
                .build();
    }
}
