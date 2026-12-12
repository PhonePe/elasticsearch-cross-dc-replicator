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

package com.phonepe.platform.es.replication.plugin.metrics;

import com.phonepe.platform.es.replication.plugin.injection.PluginProvider;
import org.elasticsearch.common.inject.Provider;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class MetricsHandlerTest {

    @Mock
    private Provider<PluginProvider> pluginProviderProvider;

    @Mock
    private PluginProvider pluginProvider;

    private PluginMetrics pluginMetrics;
    private MetricsHandler metricsHandler;

    @BeforeEach
    void setUp() {
        pluginMetrics = new PluginMetrics();
        when(pluginProviderProvider.get()).thenReturn(pluginProvider);
        when(pluginProvider.get()).thenReturn(pluginMetrics);
        metricsHandler = new MetricsHandler(pluginProviderProvider);
    }

    @Test
    void testRecordFetchCheckPointsMetrics_UpdatesAllFields() {
        metricsHandler.recordTransportFetchCheckPointsActionMetrics(1000L, 1200L);

        FetchCheckPointActionMetrics cpMetrics = pluginMetrics.getFetchCheckPointActionMetrics();
        assertEquals(1L, pluginMetrics.getPluginOpsMetrics().getOpsRead().get());
        assertEquals(1L, cpMetrics.getFetchCheckPointsCounter().get());
        assertEquals(200L, cpMetrics.getTotalFetchCheckPointsTimeTaken().get());
        assertEquals(1200L, cpMetrics.getLastFetchCheckPointsTime().get());
        assertEquals(200.0f, cpMetrics.getFetchCheckPointsAvgTimeTaken().get(), 0.001f,
                "avg = totalTime / counter = 200 / 1");
    }

    @Test
    void testRecordFetchMetaDataMetrics_UpdatesAllFields() {
        metricsHandler.recordTransportFetchMetaDataMetrics(2000L, 2500L);

        PluginOpsMetrics ops = pluginMetrics.getPluginOpsMetrics();
        FetchMetaDataActionMetrics mdMetrics = pluginMetrics.getFetchMetaDataActionMetrics();

        assertEquals(2500L, ops.getLastReadOpsTime().get());
        assertEquals(1L, ops.getOpsRead().get());
        assertEquals(1L, mdMetrics.getFetchMetaDataCounter().get());
        assertEquals(500L, mdMetrics.getTotalFetchMetaDataTimeTaken().get());
        assertEquals(500L, mdMetrics.getLastFetchMetaDataTimeTaken().get());
        assertEquals(500.0f, mdMetrics.getFetchMetaDataAvgTimeTaken().get(), 0.001f);
    }

    @Test
    void testRecordGetChangesActionMetrics_UpdatesAllFields() {
        metricsHandler.recordGetChangesActionMetrics(3000L, 3600L);

        PluginOpsMetrics ops = pluginMetrics.getPluginOpsMetrics();
        FetchChangesActionMetrics chMetrics = pluginMetrics.getFetchChangesActionMetrics();

        assertEquals(1L, ops.getOpsRead().get());
        assertTrue(ops.getLastReadOpsTime().get() > 0);
        assertEquals(1L, chMetrics.getChangesFetchCounter().get());
        assertEquals(600L, chMetrics.getChangesFetchTotalTime().get());
        assertEquals(3600L, chMetrics.getLastChangesFetchTime().get());
        assertEquals(600.0f, chMetrics.getChangesFetchAvgTime().get(), 0.001f);
    }

    @Test
    void testRecordGetReplayChangesMetrics_UpdatesAllFields() {
        metricsHandler.recordGetReplayChangesMetrics(5000L, 5800L);

        PluginOpsMetrics ops = pluginMetrics.getPluginOpsMetrics();
        ReplayChangesActionMetrics replayMetrics = pluginMetrics.getReplayChangesActionMetrics();

        assertEquals(800L, ops.getTotalWriteTime().get());
        assertEquals(5800L, ops.getLastWriteOpsTime().get());
        assertEquals(1L, ops.getOpsWritten().get());
        assertEquals(5800L, replayMetrics.getLastChangesReplayedAt().get());
        assertEquals(800L, replayMetrics.getLastChangesReplayingTimeTaken().get());
        assertEquals(1L, replayMetrics.getChangesReplayCounter().get());
        assertEquals(800L, replayMetrics.getTotalTimeTakenToReplay().get());
        assertEquals(800.0f, replayMetrics.getReplayingAvgTimeTaken().get(), 0.001f);
    }

    @Test
    void testRecordGetReplayChangesFailureMetrics_IncrementsOpsWriteFailure() {
        metricsHandler.recordGetReplayChangesFailureMetrics();
        metricsHandler.recordGetReplayChangesFailureMetrics();

        assertEquals(2L, pluginMetrics.getPluginOpsMetrics().getOpsWriteFailure().get(),
                "opsWriteFailure should be incremented — separate from opsReadFailures");
        assertEquals(0L, pluginMetrics.getPluginOpsMetrics().getOpsReadFailures().get(),
                "opsReadFailures must not be touched by replay failure");
    }

    @Test
    void testFailureCountersAreIndependent() {
        metricsHandler.recordTransportFetchCheckPointsFailureMetrics();  // opsReadFailures = 1
        metricsHandler.recordTransportFetchMetaDataFailureMetrics();     // opsReadFailures = 2
        metricsHandler.recordGetChangesActionFailureMetrics();           // opsReadFailures = 3
        metricsHandler.recordGetReplayChangesFailureMetrics();           // opsWriteFailure = 1

        assertEquals(3L, pluginMetrics.getPluginOpsMetrics().getOpsReadFailures().get(),
                "All read failure methods share opsReadFailures counter");
        assertEquals(1L, pluginMetrics.getPluginOpsMetrics().getOpsWriteFailure().get(),
                "Only replay failure increments opsWriteFailure");
    }

    @Test
    void testOpsReadIsSharedAcrossReadMethods() {
        metricsHandler.recordTransportFetchCheckPointsActionMetrics(0L, 100L); // opsRead = 1
        metricsHandler.recordTransportFetchMetaDataMetrics(0L, 100L);         // opsRead = 2
        metricsHandler.recordGetChangesActionMetrics(0L, 100L);               // opsRead = 3

        assertEquals(3L, pluginMetrics.getPluginOpsMetrics().getOpsRead().get(),
                "opsRead is shared across all read metric methods");
        assertEquals(0L, pluginMetrics.getPluginOpsMetrics().getOpsWritten().get(),
                "opsWritten must not be touched by read methods");
    }
}
