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

package com.phonepe.platform.es.connector.sink.metrics;

import com.codahale.metrics.DefaultSettableGauge;
import com.codahale.metrics.MetricRegistry;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.phonepe.plaftorm.es.replicator.commons.utils.MetricUtils;
import com.phonepe.platform.es.replicator.models.ReplayTranslogChangesRequest;
import com.phonepe.platform.es.replicator.models.ReplayTranslogChangesResponse;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import lombok.extern.slf4j.Slf4j;
import lombok.val;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static com.phonepe.platform.es.connector.sink.metrics.SinkMetricsConstant.PREFIX;
import static com.phonepe.platform.es.connector.sink.metrics.SinkMetricsConstant.TRANSLOG_APPLY_TIME;
import static com.phonepe.platform.es.connector.sink.metrics.SinkMetricsConstant.TRANSLOG_BATCH_SIZE;
import static com.phonepe.platform.es.connector.sink.metrics.SinkMetricsConstant.TRANSLOG_BYTES_COUNT;
import static com.phonepe.platform.es.connector.sink.metrics.SinkMetricsConstant.TRANSLOG_CONSUMPTION;
import static com.phonepe.platform.es.connector.sink.metrics.SinkMetricsConstant.TRANSLOG_FETCH_BYTES;
import static com.phonepe.platform.es.connector.sink.metrics.SinkMetricsConstant.TRANSLOG_REPLAY_SQG;
import static com.phonepe.platform.es.connector.sink.metrics.SinkMetricsConstant.TRANSLOG_REPLAY_SQL;
import static com.phonepe.platform.es.connector.sink.metrics.SinkMetricsConstant.TRANSLOG_REPLAY_SQM;

@Singleton
@Slf4j
public class SinkMetricsHandler {

    private final MetricRegistry metricRegistry;
    private final DefaultSettableGauge<Long> settableGauge;
    private final DefaultSettableGauge<Long> batchSize;
    private final ReplicatorClusterInfo replicatorClusterInfo;
    private static final Map<String, DefaultSettableGauge<Long>> defaultSettableGaugeMap = new ConcurrentHashMap<>();

    @Inject
    public SinkMetricsHandler(MetricRegistry metricRegistry,
                              ReplicatorClusterInfo replicatorClusterInfo){
        this.metricRegistry = metricRegistry;
        settableGauge = new DefaultSettableGauge<>();
        batchSize = new DefaultSettableGauge<>();
        this.replicatorClusterInfo = replicatorClusterInfo;
        this.metricRegistry.register(MetricUtils.metricName(PREFIX, TRANSLOG_APPLY_TIME, replicatorClusterInfo.getName()), settableGauge);
        this.metricRegistry.register(MetricUtils.metricName(PREFIX, TRANSLOG_BATCH_SIZE, replicatorClusterInfo.getName()), batchSize);
    }


    public void recordSinkTranslogMetrics(ReplayTranslogChangesRequest translogChanges, ReplayTranslogChangesResponse translogChangesResponse) {
        recordSinkTranslogMetrics(translogChanges.getIndexName(), translogChanges.getShardId(),
                translogChanges.translogSize(), translogChangesResponse, translogChanges.getTranslogs().size());
    }

    public void recordSinkTranslogMetrics(String indexName, int shardId, long translogSizeInBytes,
                                          ReplayTranslogChangesResponse translogChangesResponse, long batchSizeValue) {
        Object[] params = new Object[] {replicatorClusterInfo.getName(), indexName, shardId};
        metricRegistry.counter(MetricUtils.metricName(PREFIX, TRANSLOG_BYTES_COUNT, params))
                .inc(translogSizeInBytes);
        metricRegistry.meter(MetricUtils.metricName(PREFIX, TRANSLOG_FETCH_BYTES, params))
                .mark();
        metricRegistry.meter(MetricUtils.metricName(PREFIX, TRANSLOG_CONSUMPTION, params))
                .mark();
        settableGauge.setValue(System.currentTimeMillis());
        batchSize.setValue(batchSizeValue);

        pushSeqNoMetrics(indexName, shardId, translogChangesResponse);
    }

    private void pushSeqNoMetrics(String indexName, int shardId, ReplayTranslogChangesResponse translogChangesResponse) {
        recordSeqNo(TRANSLOG_REPLAY_SQM, indexName, shardId, translogChangesResponse.getSequence());
        recordSeqNo(TRANSLOG_REPLAY_SQL, indexName, shardId, translogChangesResponse.getLastKnownLocalCheckpoint());
        recordSeqNo(TRANSLOG_REPLAY_SQG, indexName, shardId, translogChangesResponse.getLastKnownGlobalCheckpoint());
    }

    private void recordSeqNo(String seqMetricName, String indexName, int shardId, long seqNo) {
        String seqNoMetricName = MetricUtils.metricName(PREFIX, seqMetricName,
                replicatorClusterInfo.getName(), indexName, shardId);

        val gauge = defaultSettableGaugeMap.computeIfAbsent(seqNoMetricName,
                k -> this.metricRegistry.register(seqNoMetricName, new DefaultSettableGauge<>(seqNo)));

        gauge.setValue(seqNo);
    }
}
