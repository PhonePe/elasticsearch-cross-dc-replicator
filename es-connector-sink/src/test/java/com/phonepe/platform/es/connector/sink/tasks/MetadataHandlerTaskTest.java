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

package com.phonepe.platform.es.connector.sink.tasks;

import com.phonepe.plaftorm.es.replicator.commons.job.JobContext;
import com.phonepe.plaftorm.es.replicator.commons.job.JobResponseCombiner;
import com.phonepe.platform.es.connector.sink.processors.metadata.MetadataMessagesStreamProcessor;
import com.phonepe.platform.es.replicator.models.exceptions.ReplicatorError;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class MetadataHandlerTaskTest {

    @Mock
    private MetadataMessagesStreamProcessor metadataMessagesStreamProcessor;

    @Mock
    private JobContext<Void> context;

    @Mock
    private JobResponseCombiner<Void> responseCombiner;

    private MetadataHandlerTask task;

    @BeforeEach
    void setUp() {
        task = new MetadataHandlerTask(metadataMessagesStreamProcessor);
    }

    @Test
    void testJobId_ReturnsClassName() {
        assertEquals("MetadataHandlerTask", task.jobId());
    }

    @Test
    void testCancel_StopsStreamProcessor() throws Exception {
        doNothing().when(metadataMessagesStreamProcessor).stop();

        task.cancel();

        verify(metadataMessagesStreamProcessor).stop();
    }

    @Test
    void testCancel_WhenStopThrows_PropagatesAsReplicatorError() throws Exception {
        doThrow(new RuntimeException("stop failed"))
                .when(metadataMessagesStreamProcessor).stop();

        ReplicatorError error = assertThrows(ReplicatorError.class, () -> task.cancel());
        assertNotNull(error.getCause());
        assertEquals("stop failed", error.getCause().getMessage());
    }

    @Test
    void testExecute_StartsStreamProcessor() throws Exception {
        when(context.isStopped()).thenReturn(true);
        when(context.isCancelled()).thenReturn(true);

        task.execute(context, responseCombiner);

        verify(metadataMessagesStreamProcessor).start();
    }

    @Test
    void testExecute_WhenContextStopped_CancelsAndReturnsNull() throws Exception {
        when(context.isStopped()).thenReturn(true);
        when(context.isCancelled()).thenReturn(true);

        Void result = task.execute(context, responseCombiner);

        assertNull(result);
        verify(metadataMessagesStreamProcessor).start();
        verify(metadataMessagesStreamProcessor).stop();
    }

    @Test
    void testExecute_WhenStartThrows_PropagatesAsReplicatorError() throws Exception {
        doThrow(new RuntimeException("start failed"))
                .when(metadataMessagesStreamProcessor).start();

        ReplicatorError error = assertThrows(ReplicatorError.class,
                () -> task.execute(context, responseCombiner));
        assertNotNull(error.getCause());
        assertEquals("start failed", error.getCause().getMessage());
    }

    @Test
    void testExecute_WhenInterrupted_ReinterruptsThreadAndThrows() throws Exception {
        doNothing().when(metadataMessagesStreamProcessor).start();

        JobContext<Void> realContext = new JobContext<>(task, result -> {});

        ExecutorService executor = Executors.newSingleThreadExecutor();
        CountDownLatch started = new CountDownLatch(1);
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        AtomicReference<Boolean> interruptFlag = new AtomicReference<>();

        executor.submit(() -> {
            started.countDown();
            try {
                task.execute(realContext, responseCombiner);
            } catch (Throwable t) {
                thrown.set(t);
                interruptFlag.set(Thread.currentThread().isInterrupted());
            }
        });

        assertTrue(started.await(2, TimeUnit.SECONDS));
        Thread.sleep(200);
        executor.shutdownNow();
        executor.awaitTermination(5, TimeUnit.SECONDS);

        assertNotNull(thrown.get(), "Expected an exception to be thrown");
        assertInstanceOf(ReplicatorError.class, thrown.get(), "Expected ReplicatorError but got: " + thrown.get().getClass().getName());
        assertTrue(interruptFlag.get(), "Thread interrupt flag should be restored");
    }

    @Test
    void testExecute_LoopsUntilContextStops() throws Exception {
        doNothing().when(metadataMessagesStreamProcessor).start();
        doNothing().when(metadataMessagesStreamProcessor).stop();

        when(context.isStopped()).thenReturn(false, false, true);
        when(context.isCancelled()).thenReturn(false, false, true);

        ExecutorService executor = Executors.newSingleThreadExecutor();
        AtomicReference<Void> result = new AtomicReference<>();

        executor.submit(() -> {
            result.set(task.execute(context, responseCombiner));
        });

        executor.shutdown();
        boolean completed = executor.awaitTermination(30, TimeUnit.SECONDS);

        assertTrue(completed, "Task should complete when context is stopped");
        verify(metadataMessagesStreamProcessor).start();
        verify(metadataMessagesStreamProcessor).stop();
    }
}


