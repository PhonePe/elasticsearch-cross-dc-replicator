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

package com.phonepe.platform.es.connector.source;

import com.phonepe.plaftorm.es.replicator.commons.lifecycle.ManagedLifecycle;
import com.phonepe.plaftorm.es.replicator.commons.queue.MessageQueue;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.source.config.LargeTranslogCleanupConfig;
import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;
import lombok.extern.slf4j.Slf4j;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

import static com.phonepe.platform.es.replicator.models.StoredLargeTranslogDocument.STORED_AT_FIELD;

@Slf4j
@Singleton
public class LargeTranslogCleanupJob implements ManagedLifecycle {

    private final ESClient esClient;
    private final String largeTranslogIndexName;
    private final LargeTranslogCleanupConfig cleanupConfig;
    private final ScheduledExecutorService scheduler;
    private final SourceEventsPublisher eventsPublisher;
    private final long retentionMs;

    @Inject
    public LargeTranslogCleanupJob(final ESClient esClient,
                                   final SourceConnectorConfig sourceConnectorConfig,
                                   final SourceEventsPublisher eventsPublisher,
                                   final MessageQueue<TranslogChanges> translogMessageQueue) {
        log.info("Initializing LargeTranslogCleanupJob");
        this.esClient = esClient;
        this.largeTranslogIndexName = sourceConnectorConfig.getTasksConfig()
                .getShardReplicationTaskConfig()
                .getLargeTranslogIndexName();
        this.cleanupConfig = sourceConnectorConfig.getLargeTranslogCleanupConfig();
        this.eventsPublisher = eventsPublisher;
        if (cleanupConfig != null && cleanupConfig.isEnabled()) {
            this.retentionMs = translogMessageQueue.getRetentionMs();
            log.info("Large translog cleanup will use retention.ms={}", retentionMs);

            final ThreadFactory threadFactory = runnable -> {
                final Thread thread = new Thread(runnable, "large-translog-cleanup");
                thread.setDaemon(true);
                return thread;
            };
            this.scheduler = Executors.newSingleThreadScheduledExecutor(threadFactory);
        } else {
            this.scheduler = null;
            retentionMs = -1L;
            log.info("Large translog cleanup is disabled; skipping retention.ms resolution and executor creation.");
        }
    }


    @Override
    public void start() {
        if (cleanupConfig == null || !cleanupConfig.isEnabled()) {
            log.info("Large translog cleanup is disabled. Skipping scheduling.");
        } else {
            final long pollIntervalSecs = cleanupConfig.getPollIntervalInSecs();
            log.info("Scheduling large translog cleanup every {}s, retention: {}ms, index: {}",
                    pollIntervalSecs, retentionMs, largeTranslogIndexName);
            scheduler.scheduleWithFixedDelay(this::cleanup, pollIntervalSecs, pollIntervalSecs, TimeUnit.SECONDS);
        }
    }

    private void cleanup() {
        try {
            final long cutoff = System.currentTimeMillis() - retentionMs;
            log.info("Running large translog cleanup on index: {} for documents older than {}ms (cutoff epochMillis: {})",
                    largeTranslogIndexName, retentionMs, cutoff);
            final long deleted = esClient.deleteDocumentsOlderThan(largeTranslogIndexName, STORED_AT_FIELD, cutoff);
            log.info("Large translog cleanup deleted {} stale document(s) from index: {}", deleted, largeTranslogIndexName);
            if (deleted > 0) {
                eventsPublisher.fireLargeTranslogCleanupCompletedEvent(largeTranslogIndexName, deleted, retentionMs);
            }
        } catch (final Exception e) {
            log.error("Large translog cleanup failed for index: {}. Will retry on next scheduled run.", largeTranslogIndexName, e);
            eventsPublisher.fireLargeTranslogCleanupFailedEvent(largeTranslogIndexName, retentionMs, e.getMessage());
        }
    }

    @Override
    public void stop() {
        log.info("Stopping large translog cleanup service");
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }
}
