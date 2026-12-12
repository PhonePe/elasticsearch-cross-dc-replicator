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

package com.phonepe.platform.es.connector.source.managers;

import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class GracefulShutdownManagerTest {


    @Mock
    private SourceEventsPublisher eventsPublisher;

    private GracefulShutdownManager shutdownManager;

    @BeforeEach
    void setUp() {
        shutdownManager = new GracefulShutdownManager(eventsPublisher);
    }


    @Test
    void testShutdown_withActiveTasks_waitsForCompletion() throws InterruptedException {
        shutdownManager.registerTask();
        shutdownManager.registerTask();
        final Runnable cancelCallback = mock(Runnable.class);
        final CountDownLatch shutdownStarted = new CountDownLatch(1);
        final ExecutorService executor = Executors.newSingleThreadExecutor();

        executor.submit(() -> {
            shutdownStarted.countDown();
            shutdownManager.shutdown(cancelCallback);
        });

        assertTrue(shutdownStarted.await(1, TimeUnit.SECONDS));

        await().atMost(2, SECONDS)
                .untilAsserted(() -> {
                    verify(eventsPublisher).fireShutdownInitiatedEvent(2);
                    verify(cancelCallback).run();
                });
        shutdownManager.taskCompleted();
        shutdownManager.taskCompleted();
        executor.shutdown();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        await().atMost(2, SECONDS)
                .untilAsserted(() -> verify(eventsPublisher).fireShutdownCompletedEvent(0, false));
    }

    @Test
    void testShutdown_CompletesWithTimeout() {
        shutdownManager.registerTask();
        shutdownManager.registerTask();
        final Runnable cancelCallback = mock(Runnable.class);
        final ExecutorService executor = Executors.newSingleThreadExecutor();

        executor.submit(() -> shutdownManager.shutdown(cancelCallback));

        await().atMost(2, SECONDS)
                .untilAsserted(() -> verify(eventsPublisher).fireShutdownInitiatedEvent(2));
        await().atMost(35, SECONDS)
                .untilAsserted(() -> verify(eventsPublisher).fireShutdownCompletedEvent(2, true));
        executor.shutdown();
        shutdownManager.taskCompleted();
        shutdownManager.taskCompleted();
    }

    @Test
    void testShutdown_calledMultipleTimes_onlyExecutesOnce() {
        final Runnable cancelCallback1 = mock(Runnable.class);
        final Runnable cancelCallback2 = mock(Runnable.class);

        shutdownManager.shutdown(cancelCallback1);
        shutdownManager.shutdown(cancelCallback2);

        verify(eventsPublisher, times(1)).fireShutdownInitiatedEvent(anyInt());
        verify(cancelCallback1, times(1)).run();
        verify(cancelCallback2, never()).run();
        verify(eventsPublisher, times(1)).fireShutdownCompletedEvent(anyInt(), anyBoolean());
    }


    @Test
    void testTaskCompleted_beforeShutdown_doesNotTriggerLatch() {
        shutdownManager.registerTask();
        final Runnable cancelCallback = mock(Runnable.class);

        shutdownManager.taskCompleted();
        shutdownManager.shutdown(cancelCallback);

        verify(eventsPublisher).fireShutdownInitiatedEvent(0);
        verify(eventsPublisher).fireShutdownCompletedEvent(0, false);
    }

    @Test
    void testShutdown_withException_handlesGracefully() {
        shutdownManager.registerTask();
        final Runnable cancelCallback = () -> {
            throw new RuntimeException("Test exception");
        };
        final ExecutorService executor = Executors.newSingleThreadExecutor();

        executor.submit(() -> shutdownManager.shutdown(cancelCallback));

        await().atMost(2, SECONDS)
                .untilAsserted(() -> verify(eventsPublisher).fireShutdownInitiatedEvent(1));
        shutdownManager.taskCompleted();
        executor.shutdown();
    }

    @Test
    void testMultipleTasksRegisterAndComplete() {
        final int taskCount = 10;
        final ExecutorService executor = Executors.newSingleThreadExecutor();
        for (int i = 0; i < taskCount; i++) {
            shutdownManager.registerTask();
        }

        for (int i = 0; i < taskCount / 2; i++) {
            shutdownManager.taskCompleted();
        }
        executor.submit(() -> shutdownManager.shutdown(() -> {}));

        await().atMost(2, SECONDS)
                .untilAsserted(() -> verify(eventsPublisher).fireShutdownInitiatedEvent(5));
        for (int i = 0; i < taskCount / 2; i++) {
            shutdownManager.taskCompleted();
        }
        executor.shutdown();
    }
}

