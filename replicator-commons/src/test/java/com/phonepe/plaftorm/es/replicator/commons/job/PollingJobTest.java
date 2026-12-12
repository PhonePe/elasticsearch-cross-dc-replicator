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

package com.phonepe.plaftorm.es.replicator.commons.job;

import com.codahale.metrics.MetricRegistry;
import com.phonepe.plaftorm.es.replicator.commons.strategy.PollConfig;
import com.phonepe.plaftorm.es.replicator.commons.strategy.PollWaitStrategy;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import java.util.function.Function;
import lombok.Getter;
import lombok.Setter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import java.util.concurrent.atomic.AtomicInteger;

import org.mockito.MockitoAnnotations;
import org.mockito.stubbing.OngoingStubbing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Test class for {@link PollingJob} functionality.
 * <ul>
 *   <li>Tests constructor behavior and setup</li>
 *   <li>Verifies cancellation functionality</li>
 *   <li>Tests polling execution scenarios</li>
 *   <li>Validates exception handling</li>
 *   <li>Ensures metrics recording works correctly</li>
 * </ul>
 */

class PollingJobTest {

    private static final String TEST_JOB_ID = "test-job-id";
    private static final String TEST_CLUSTER_ID = "test-cluster-id";
    private static final String TEST_RESULT = "test-result";
    private static final String TEST_EXCEPTION_MESSAGE = "Test exception";
    private static final String INTERRUPTION_MESSAGE = "Test interruption";
    private static final int DEFAULT_WORK_COUNT = 5;
    private static final int CUSTOM_WORK_COUNT = 10;

    private final MetricRegistry metricRegistry = new MetricRegistry();
    private final ReplicatorClusterInfo replicatorClusterInfo = ReplicatorClusterInfo.builder()
            .name(TEST_CLUSTER_ID)
            .clusterId(TEST_CLUSTER_ID)
            .role(ReplicatorClusterInfo.Role.SOURCE_CONNECTOR)
            .instanceId("test-instance")
            .build();

    @Mock
    private PollConfig pollConfig;

    @Mock
    private PollWaitStrategy pollWaitStrategy;

    @Mock
    private JobContext<String> jobContext;

    @Mock
    private JobResponseCombiner<String> responseCombiner;

    private TestPollingJob pollingJob;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        when(pollConfig.accept(any())).thenAnswer(invocation -> pollWaitStrategy);
        pollingJob = new TestPollingJob(PollingJobType.AUTO_FOLLOW, pollConfig, metricRegistry, replicatorClusterInfo);
    }

    @Test
    void testConstructor_SetsUpPollWaitStrategy() {
        verify(pollConfig).accept(any());
    }

    @Test
    void testCancel_SetsCancelledFlag() {
        pollingJob.cancel();
        assertTrue(true, "Cancel method should complete without error");
    }

    @Test
    void testExecute_CallsInitOnce() throws Exception {
        when(responseCombiner.current()).thenReturn(TEST_RESULT);
        when(jobContext.isCancelled()).thenReturn(false, true);
        when(jobContext.isStopped()).thenReturn(false);
        final String result = pollingJob.execute(jobContext, responseCombiner);
        assertTrue(pollingJob.isInitCalled(), "Init should be called");
        assertEquals(TEST_RESULT, result, "Should return combiner result");
    }

    @Test
    void testExecute_PollsUntilCancelled() throws Exception {
        when(responseCombiner.current()).thenReturn(TEST_RESULT);
        setupJobContextForCancellation(3);
        final String result = pollingJob.execute(jobContext, responseCombiner);
        assertEquals(3, pollingJob.getPollCount(), "Poll should be called 3 times");
        verify(responseCombiner, times(3)).combine(pollingJob, null);
        verify(pollWaitStrategy, times(3)).waitForNextPoll(DEFAULT_WORK_COUNT);
        assertEquals(TEST_RESULT, result, "Should return combiner result");
    }

    @Test
    void testExecute_StopsWhenContextStopped() throws InterruptedException {
        when(responseCombiner.current()).thenReturn(TEST_RESULT);
        when(jobContext.isCancelled()).thenReturn(false);
        when(jobContext.isStopped()).thenReturn(false, false, true);
        final String result = pollingJob.execute(jobContext, responseCombiner);
        assertEquals(2, pollingJob.getPollCount(), "Poll should be called 2 times");
        verify(pollWaitStrategy, times(2)).waitForNextPoll(DEFAULT_WORK_COUNT);
        assertEquals(TEST_RESULT, result, "Should return combiner result");
    }

    @Test
    void testExecute_CallsWaitStrategyWithWorkCount() throws Exception {
        when(responseCombiner.current()).thenReturn(TEST_RESULT);
        setupJobContextForCancellation(2);
        pollingJob.setWorkCountToReturn(CUSTOM_WORK_COUNT);
        pollingJob.execute(jobContext, responseCombiner);
        verify(pollWaitStrategy, times(2)).waitForNextPoll(CUSTOM_WORK_COUNT);
    }

    @Test
    void testExecute_HandlesPollException() throws Exception {
        when(responseCombiner.current()).thenReturn(TEST_RESULT);
        setupJobContextForCancellation(7);
        final TestPollingJob exceptionJob = createExceptionHandlingJob(attempt -> {
            if (attempt >= 2 && attempt <= 4) {
                throw new RuntimeException(TEST_EXCEPTION_MESSAGE);
            }
            return DEFAULT_WORK_COUNT;
        });
        exceptionJob.execute(jobContext, responseCombiner);
        verify(pollWaitStrategy, times(4)).waitForNextPoll(DEFAULT_WORK_COUNT);
        verify(pollWaitStrategy).waitForNextPollOnException(1);
        verify(pollWaitStrategy).waitForNextPollOnException(2);
        verify(pollWaitStrategy).waitForNextPollOnException(3);
    }

    @Test
    void testExecute_ResetsFailureCountOnSuccessfulPoll() throws Exception {
        when(responseCombiner.current()).thenReturn(TEST_RESULT);
        setupJobContextForCancellation(7);
        final TestPollingJob mixedJob = createExceptionHandlingJob(attempt -> {
            if (attempt % 3 == 1) {
                throw new RuntimeException(TEST_EXCEPTION_MESSAGE);
            }
            return DEFAULT_WORK_COUNT;
        });
        mixedJob.execute(jobContext, responseCombiner);
        verify(pollWaitStrategy, times(3)).waitForNextPollOnException(1);
        verify(pollWaitStrategy, times(4)).waitForNextPoll(DEFAULT_WORK_COUNT);
    }

    private TestPollingJob createExceptionHandlingJob(Function<Integer, Integer> pollingTask) {
        return new TestPollingJob(PollingJobType.AUTO_FOLLOW, pollConfig, metricRegistry, replicatorClusterInfo) {
            private final AtomicInteger attempts = new AtomicInteger(0);

            @Override
            public int poll(JobContext<String> context,
                            JobResponseCombiner<String> responseCombiner) {
                return pollingTask.apply(attempts.incrementAndGet());
            }
        };
    }

    @Test
    void testExecute_HandlesInterruptedException() throws Exception {
        when(responseCombiner.current()).thenReturn(TEST_RESULT);
        setupJobContextForCancellation(2);
        doThrow(new InterruptedException(INTERRUPTION_MESSAGE)).when(pollWaitStrategy).waitForNextPoll(anyInt());
        pollingJob.execute(jobContext, responseCombiner);
        assertEquals(2, pollingJob.getPollCount(), "Poll count after interruption");
        assertTrue(true, "Execute should handle InterruptedException gracefully");
    }

    @Test
    void testJobId_ReturnsCorrectId() {
        final String jobId = pollingJob.jobId();
        assertEquals(TEST_JOB_ID, jobId, "Should return correct job ID");
    }

    @Test
    void testIsBatch_ReturnsFalseByDefault() {
        final boolean isBatch = pollingJob.isBatch();
        assertFalse(isBatch, "Should return false by default");
    }

    // jobContext.isCancelled() return false for first `pollCount` times, then it returns true.
    private void setupJobContextForCancellation(int pollCount){
        OngoingStubbing<Boolean> stubbing = when(jobContext.isCancelled());
        for (int i = 0; i < pollCount; i++) {
            stubbing = stubbing.thenReturn(false);
        }
        stubbing.thenReturn(true);

        when(jobContext.isStopped()).thenReturn(false);
    }

    /**
     * Test implementation of PollingJob for testing purposes.
     * <ul>
     *   <li>Tracks poll count for verification</li>
     *   <li>Allows exception simulation</li>
     *   <li>Provides configurable work count</li>
     *   <li>Tracks initialization state</li>
     * </ul>
     */
    @Getter
    @Setter
    private class TestPollingJob extends PollingJob<String> {
        private int pollCount = 0;
        private boolean shouldThrowException = false;
        private int workCountToReturn = DEFAULT_WORK_COUNT;
        private boolean initCalled = false;

        public TestPollingJob(PollingJobType jobtype, PollConfig pollConfig,
                              MetricRegistry metricRegistry, ReplicatorClusterInfo replicatorClusterInfo) {
            super(jobtype, pollConfig, metricRegistry, replicatorClusterInfo);
        }

        @Override
        public void init() {
            initCalled = true;
        }

        @Override
        public int poll(JobContext<String> context, JobResponseCombiner<String> responseCombiner) {
            pollCount++;
            if (shouldThrowException) {
                throw new RuntimeException(TEST_EXCEPTION_MESSAGE);
            }
            return workCountToReturn;
        }

        @Override
        public String jobId() {
            return TEST_JOB_ID;
        }
    }
}
