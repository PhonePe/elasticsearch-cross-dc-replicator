package com.phonepe.platform.es.connector.source.managers;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Manages graceful shutdown of the application
 */
@Slf4j
@Singleton
public class GracefulShutdownManager {

    private final SourceEventsPublisher eventsPublisher;
    private final AtomicBoolean shutdownInitiated = new AtomicBoolean(false);

    private final CountDownLatch shutdownLatch = new CountDownLatch(1);
    private final AtomicInteger activeTaskCount = new AtomicInteger(0);

    private static final long SHUTDOWN_TIMEOUT_SECONDS = 30;

    @Inject
    public GracefulShutdownManager(SourceEventsPublisher eventsPublisher) {
        this.eventsPublisher = eventsPublisher;
    }

    public void registerTask() {
        final int count = activeTaskCount.incrementAndGet();
        log.debug("Task registered. Active tasks: {}", count);
    }

    public void taskCompleted() {
        final int remaining = activeTaskCount.decrementAndGet();
        log.info("Task completed. Remaining active tasks: {}", remaining);

        if (shutdownInitiated.get() && remaining == 0) {
            shutdownLatch.countDown();
            log.info("All tasks completed during shutdown");
        }
    }

    /**
     * Initiates graceful shutdown and waits for active tasks to complete.
     * @param cancelJobsCallback Callback to cancel all running jobs (typically tasksManager::cancelAllRunningJobs)
     */
    public void shutdown(final Runnable cancelJobsCallback) {
        if (!shutdownInitiated.compareAndSet(false, true)) {
            log.warn("Shutdown already initiated, skipping duplicate shutdown request");
            return;
        }

        try {
            log.info("Starting graceful shutdown process...");

            final int currentTaskCount = activeTaskCount.get();
            log.info("Active tasks at shutdown: {}", currentTaskCount);
            eventsPublisher.fireShutdownInitiatedEvent(currentTaskCount);

            log.info("Cancelling all running jobs...");
            cancelJobsCallback.run();

            if (currentTaskCount > 0) {
                log.info("Waiting for {} tasks to complete (timeout: {} seconds)...", currentTaskCount, SHUTDOWN_TIMEOUT_SECONDS);
                final boolean completed = shutdownLatch.await(SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS);

                if (completed) {
                    log.info("All tasks completed successfully");
                    eventsPublisher.fireShutdownCompletedEvent(0, false);
                } else {
                    final int remainingTasks = activeTaskCount.get();
                    log.warn("Timeout waiting for tasks to complete. {} tasks still pending.", remainingTasks);
                    eventsPublisher.fireShutdownCompletedEvent(remainingTasks, true);
                }
            } else {
                log.info("No active tasks to wait for");
                eventsPublisher.fireShutdownCompletedEvent(0, false);
            }

            log.info("Graceful shutdown completed successfully");

        } catch (final InterruptedException e) {
            log.error("Shutdown interrupted", e);
            Thread.currentThread().interrupt();
        } catch (final Exception e) {
            log.error("Error during graceful shutdown", e);
        }
    }
}

