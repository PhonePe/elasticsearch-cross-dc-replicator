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

import com.phonepe.plaftorm.es.replicator.commons.queue.MessageQueue;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.source.config.LargeTranslogCleanupConfig;
import com.phonepe.platform.es.connector.source.config.ShardReplicationTaskConfig;
import com.phonepe.platform.es.connector.source.config.TasksConfig;
import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.io.IOException;
import java.lang.reflect.Method;

import static com.phonepe.platform.es.replicator.models.StoredLargeTranslogDocument.STORED_AT_FIELD;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class LargeTranslogCleanupJobTest {

    @Mock
    private ESClient esClient;

    @Mock
    private SourceConnectorConfig sourceConnectorConfig;

    @Mock
    private TasksConfig tasksConfig;

    @Mock
    private ShardReplicationTaskConfig shardReplicationTaskConfig;

    @Mock
    private LargeTranslogCleanupConfig cleanupConfig;

    @Mock
    private SourceEventsPublisher eventsPublisher;

    @Mock
    private MessageQueue<TranslogChanges> translogMessageQueue;

    private LargeTranslogCleanupJob cleanupJob;

    private static final String INDEX_NAME = "test-large-translog";
    private static final long RETENTION_MS = 604800000L; // 7 days

    @BeforeEach
    void setUp() {
        when(sourceConnectorConfig.getTasksConfig()).thenReturn(tasksConfig);
        when(tasksConfig.getShardReplicationTaskConfig()).thenReturn(shardReplicationTaskConfig);
        when(shardReplicationTaskConfig.getLargeTranslogIndexName()).thenReturn(INDEX_NAME);
        when(sourceConnectorConfig.getLargeTranslogCleanupConfig()).thenReturn(cleanupConfig);
        when(cleanupConfig.isEnabled()).thenReturn(true);
        when(translogMessageQueue.getRetentionMs()).thenReturn(RETENTION_MS);

        cleanupJob = newJob();
    }

    @AfterEach
    void tearDown() {
        if (cleanupJob != null) {
            cleanupJob.stop();
        }
    }

    private LargeTranslogCleanupJob newJob() {
        return new LargeTranslogCleanupJob(esClient, sourceConnectorConfig, eventsPublisher, translogMessageQueue);
    }

    @Test
    void testConstructor_WhenEnabled_ResolvesRetentionMsOnceFromQueue() {
        verify(translogMessageQueue).getRetentionMs();
    }

    @Test
    void testConstructor_WhenEnabledAndKafkaUnreadable_FailsHard() {
        when(translogMessageQueue.getRetentionMs())
                .thenThrow(new IllegalStateException("retention.ms not set for topic: test"));

        IllegalStateException ex = assertThrows(IllegalStateException.class, this::newJob);
        assertTrue(ex.getMessage().contains("retention.ms"));
    }

    @Test
    void testConstructor_WhenQueueDoesNotSupportRetention_FailsHard() {
        when(translogMessageQueue.getRetentionMs())
                .thenThrow(new UnsupportedOperationException("Retention period is not available for queue type: HTTP"));

        assertThrows(UnsupportedOperationException.class, this::newJob);
    }

    @Test
    void testConstructor_WhenDisabled_DoesNotReadFromQueue() {
        when(cleanupConfig.isEnabled()).thenReturn(false);
        @SuppressWarnings("unchecked")
        MessageQueue<TranslogChanges> freshQueue = mock(MessageQueue.class);

        LargeTranslogCleanupJob disabledJob = new LargeTranslogCleanupJob(
                esClient, sourceConnectorConfig, eventsPublisher, freshQueue);

        verifyNoInteractions(freshQueue);
        disabledJob.stop();
    }

    @Test
    void testStart_WhenDisabled_DoesNotSchedule() {
        when(cleanupConfig.isEnabled()).thenReturn(false);
        LargeTranslogCleanupJob disabledJob = newJob();

        assertDoesNotThrow(disabledJob::start);

        verifyNoInteractions(esClient);
        disabledJob.stop();
    }

    @Test
    void testStart_WhenConfigIsNull_DoesNotSchedule() {
        when(sourceConnectorConfig.getLargeTranslogCleanupConfig()).thenReturn(null);
        LargeTranslogCleanupJob jobWithNullConfig = newJob();

        assertDoesNotThrow(jobWithNullConfig::start);

        verifyNoInteractions(esClient);
        jobWithNullConfig.stop();
    }

    @Test
    void testStart_WhenEnabled_SchedulesSuccessfully() {
        when(cleanupConfig.getPollIntervalInSecs()).thenReturn(60);

        assertDoesNotThrow(() -> cleanupJob.start());
    }

    @Test
    void testCleanup_Success_EmitsCompletedEventWithRetentionMs() throws Exception {
        when(esClient.deleteDocumentsOlderThan(eq(INDEX_NAME), eq(STORED_AT_FIELD), anyLong())).thenReturn(50L);

        invokePrivateCleanupMethod();

        ArgumentCaptor<Long> cutoffCaptor = ArgumentCaptor.forClass(Long.class);
        verify(esClient).deleteDocumentsOlderThan(eq(INDEX_NAME), eq(STORED_AT_FIELD), cutoffCaptor.capture());

        long expectedCutoff = System.currentTimeMillis() - RETENTION_MS;
        long actualCutoff = cutoffCaptor.getValue();
        assertTrue(Math.abs(expectedCutoff - actualCutoff) < 1000,
                "Cutoff epoch millis calculation is incorrect");

        verify(eventsPublisher).fireLargeTranslogCleanupCompletedEvent(eq(INDEX_NAME), eq(50L), eq(RETENTION_MS));
    }

    @Test
    void testCleanup_NoDeletions_DoesNotEmitCompletedEvent() throws Exception {
        when(esClient.deleteDocumentsOlderThan(eq(INDEX_NAME), eq(STORED_AT_FIELD), anyLong())).thenReturn(0L);

        invokePrivateCleanupMethod();

        verify(eventsPublisher, never())
                .fireLargeTranslogCleanupCompletedEvent(anyString(), anyLong(), anyLong());
    }

    @Test
    void testCleanup_HandlesExceptionGracefully_EmitsFailedEvent() throws Exception {
        when(esClient.deleteDocumentsOlderThan(eq(INDEX_NAME), eq(STORED_AT_FIELD), anyLong()))
                .thenThrow(new IOException("ES Cluster unreachable"));

        assertDoesNotThrow(this::invokePrivateCleanupMethod);

        verify(esClient).deleteDocumentsOlderThan(eq(INDEX_NAME), eq(STORED_AT_FIELD), anyLong());
        verify(eventsPublisher).fireLargeTranslogCleanupFailedEvent(eq(INDEX_NAME), eq(RETENTION_MS), anyString());
    }

    private void invokePrivateCleanupMethod() throws Exception {
        Method cleanupMethod = LargeTranslogCleanupJob.class.getDeclaredMethod("cleanup");
        cleanupMethod.setAccessible(true);
        cleanupMethod.invoke(cleanupJob);
    }
}