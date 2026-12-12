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

package com.phonepe.platform.es.replication.plugin.actions.stats;

import com.phonepe.platform.es.replication.plugin.actions.stats.models.*;
import java.io.IOException;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

public class PluginStatsResponseTest extends AbstractWireSerializingTestCase<PluginStatsResponse> {

    @Override
    protected Writeable.Reader<PluginStatsResponse> instanceReader() {
        return PluginStatsResponse::new;
    }

    @Override
    protected PluginStatsResponse createTestInstance() {
        return new PluginStatsResponse(new FetchChangesMetrics(1L, 0.1f, 2L, 3L),
                new FetchCheckPointMetrics(1L, 2L, 3L, 0.1f),
                new FetchMetaDataMetrics(1L, 2L, 3L, 0.1f),
                new ReplayChangesMetrics(1L, 2L, 0.1f, 3L, 4L),
                new OpsMetrics(1L, 2L, 3L, 4L, 5L, 6L, 7L));
    }

    @Override
    protected PluginStatsResponse mutateInstance(PluginStatsResponse pluginStatsResponse) throws IOException {
        FetchChangesMetrics fetchChangesMetrics = pluginStatsResponse.getFetchChangesMetrics();
        FetchCheckPointMetrics fetchCheckPointMetrics = pluginStatsResponse.getFetchCheckPointMetrics();
        FetchMetaDataMetrics fetchMetaDataMetrics = pluginStatsResponse.getFetchMetaDataMetrics();
        ReplayChangesMetrics replayChangesMetrics = pluginStatsResponse.getReplayChangesMetrics();
        OpsMetrics opsMetrics = pluginStatsResponse.getOpsMetrics();

        FetchChangesMetrics mutatedFetchChangesMetrics = new FetchChangesMetrics(
                fetchChangesMetrics.getLastChangesFetchTime()+ 1,
                fetchChangesMetrics.getChangesFetchAvgTime() + 0.5f,
                fetchChangesMetrics.getChangesFetchCounter() + 1,
                fetchChangesMetrics.getChangesFetchTotalTime() + 1
        );

        return new PluginStatsResponse(
                mutatedFetchChangesMetrics,
                fetchCheckPointMetrics,
                fetchMetaDataMetrics,
                replayChangesMetrics,
                opsMetrics
        );
    }
}
