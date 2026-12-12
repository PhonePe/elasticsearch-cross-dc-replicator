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

package com.phonepe.platform.es.connector.source.tasks;

import com.codahale.metrics.MetricRegistry;
import com.phonepe.plaftorm.es.replicator.commons.queue.MessageQueue;
import com.phonepe.plaftorm.es.replicator.commons.strategy.FixedTimeWaitPollConfig;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.source.config.IndexReplicationPattern;
import com.phonepe.platform.es.connector.source.config.MetadataReplicationTaskConfig;
import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import com.phonepe.platform.es.connector.source.managers.SourceReplicationManager;
import com.phonepe.platform.es.connector.source.managers.TasksManager;
import com.phonepe.platform.es.connector.source.store.IndexMetadataStore;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.metadata.Metadata;
import com.phonepe.platform.es.replicator.models.replication.ReplicationAction;
import com.phonepe.platform.es.replicator.models.replication.ReplicationCommand;
import io.appform.signals.signalhandlers.SignalConsumer;
import io.appform.signals.signals.ConsumingSyncSignal;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;

import java.lang.reflect.Field;
import java.util.concurrent.ScheduledFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class MetadataReplicationTaskTest {
    @Mock private ESClient sourceEsClient;
    @Mock private MessageQueue<Metadata> metadataMessageSink;
    @Mock private IndexMetadataStore indexMetadataStore;
    @Mock private IndexReplicationPattern indexReplicationPattern;
    @Mock private SourceEventsPublisher sourceEventsPublisher;
    @Mock private SourceReplicationManager sourceReplicationManager;
    @Mock private TasksManager tasksManager;
    @Mock private MetricRegistry metricRegistry;
    @Mock private ReplicatorClusterInfo replicatorClusterInfo;
    @Mock private MetadataReplicationTaskConfig taskConfig;
    @Mock private ConsumingSyncSignal<ReplicationCommand> connectorStateSignal;

    private MetadataReplicationTask task;

    @BeforeEach
    void setUp() {
        when(taskConfig.getPollConfig()).thenReturn(Mockito.mock(FixedTimeWaitPollConfig.class));
        task = MetadataReplicationTask.builder()
                .sourceEsClient(sourceEsClient)
                .metadataMessageSink(metadataMessageSink)
                .taskConfig(taskConfig)
                .metricRegistry(metricRegistry)
                .indexMetadataStore(indexMetadataStore)
                .replicatorClusterInfo(replicatorClusterInfo)
                .indexReplicationPattern(indexReplicationPattern)
                .sourceEventsPublisher(sourceEventsPublisher)
                .sourceReplicationManager(sourceReplicationManager)
                .tasksManager(tasksManager)
                .build();
    }

    @Test
    void testJobId() {
        assertEquals("MetadataReplicationTask", task.jobId());
    }

    @Test
    void testCancel() throws Exception {
        final ScheduledFuture<?> scheduledFuture = mock(ScheduledFuture.class);
        final Field f = MetadataReplicationTask.class.getDeclaredField("fullMetadataPublishScheduleFuture");
        f.setAccessible(true);
        f.set(task, scheduledFuture);
        task.cancel();
        verify(scheduledFuture).cancel(true);
        verify(tasksManager).cancel(task.jobId());
    }

    @Test
    void testInitRegistersConnectorStateChangeCallbackAndCancelsOnStop() {
        when(taskConfig.getJitterMaxIntervalInSeconds()).thenReturn(1);
        when(taskConfig.getFullMetadataPushIntervalInSeconds()).thenReturn(2);
        when(sourceReplicationManager.getOnConnectorStateChange()).thenReturn(connectorStateSignal);

        task.init();
        final ArgumentCaptor<SignalConsumer<ReplicationCommand>> captor = ArgumentCaptor.forClass(SignalConsumer.class);
        verify(connectorStateSignal).connect(captor.capture());
        final SignalConsumer<ReplicationCommand> consumer = captor.getValue();
        final ReplicationCommand stopCommand = ReplicationCommand.builder().state(ReplicationAction.STOP).build();
        consumer.consume(stopCommand);
        verify(tasksManager).cancel(task.jobId());
    }
}
