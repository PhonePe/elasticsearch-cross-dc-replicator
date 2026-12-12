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

package com.phonepe.platform.es.connector.source.metrics;

import static com.phonepe.platform.es.connector.source.metrics.SourceMetricsConstants.LAST_SYNCED_GLOBAL_CHECKPOINT;
import static com.phonepe.platform.es.connector.source.metrics.SourceMetricsConstants.LAST_SYNCED_GLOBAL_CHECKPOINT_VALUE;
import static com.phonepe.platform.es.connector.source.metrics.SourceMetricsConstants.PREFIX;
import static com.phonepe.platform.es.connector.source.metrics.SourceMetricsConstants.RETENTION_LEASE_RENEWAL_SEQ_NO;
import static com.phonepe.platform.es.connector.source.metrics.SourceMetricsConstants.TRANSLOG_PUSH_TIME;
import static com.phonepe.platform.es.connector.source.metrics.SourceMetricsConstants.TRANSLOG_SHARD_BATCH_SIZE;
import static com.phonepe.platform.es.connector.source.metrics.SourceMetricsConstants.TRANSLOG_SHARD_BYTES_COUNT;
import static com.phonepe.platform.es.connector.source.metrics.SourceMetricsConstants.TRANSLOG_SHARD_FETCH_SIZE;
import static com.phonepe.platform.es.connector.source.metrics.SourceMetricsConstants.TRANSLOG_SHARD_PUSH_DURATION;
import static com.phonepe.platform.es.connector.source.metrics.SourceMetricsConstants.TRANSLOG_SHARD_RATE;

import com.codahale.metrics.DefaultSettableGauge;
import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.SettableGauge;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.phonepe.plaftorm.es.replicator.commons.utils.MetricUtils;
import com.phonepe.platform.es.replicator.models.EsGetTranslogChangesResponse;
import com.phonepe.platform.es.replicator.models.GetTranslogChangesRequest;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import lombok.NonNull;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Singleton
public class SourceMetricsHandler {

    private final MetricRegistry metricRegistry;
    private final SettableGauge<Long> settableGauge;
    private final SettableGauge<Long> batchSize;
    private final ReplicatorClusterInfo replicatorClusterInfo;
    private static final Map<String, DefaultSettableGauge<Long>> defaultSettableGaugeMap = new ConcurrentHashMap<>();

    @Inject
    public SourceMetricsHandler(MetricRegistry metricRegistry,
                                ReplicatorClusterInfo replicatorClusterInfo){
        this.metricRegistry = metricRegistry;
        settableGauge = new DefaultSettableGauge<>();
        batchSize = new DefaultSettableGauge<>();
        this.replicatorClusterInfo = replicatorClusterInfo;
        metricRegistry.register(MetricUtils.metricName(PREFIX, TRANSLOG_PUSH_TIME, replicatorClusterInfo.getName()), settableGauge);
        metricRegistry.register(MetricUtils.metricName(PREFIX, TRANSLOG_SHARD_BATCH_SIZE, replicatorClusterInfo.getName()), batchSize);
    }

    public void recordTranslogPushTime(String indexName, int shardId, long timeTaken) {
        Object[] params = new Object[] {replicatorClusterInfo.getName(), indexName, shardId};
        metricRegistry.histogram(MetricUtils.metricName(PREFIX, TRANSLOG_SHARD_PUSH_DURATION, params))
                .update(timeTaken);
    }

    public void recordSourceTranslogMetrics(TranslogChanges translogChanges, EsGetTranslogChangesResponse esGetChangesResponse){

        Object[] params = new Object[] {replicatorClusterInfo.getName(), translogChanges.getIndexName(), translogChanges.getShardId()};

        metricRegistry.counter(MetricUtils.metricName(PREFIX, TRANSLOG_SHARD_BYTES_COUNT, params))
                .inc(translogChanges.translogSize());
        metricRegistry.counter(MetricUtils.metricName(PREFIX, TRANSLOG_SHARD_BYTES_COUNT, params))
                .inc(translogChanges.translogSize());
        metricRegistry.meter(MetricUtils.metricName(PREFIX, TRANSLOG_SHARD_FETCH_SIZE, params)).mark();

        metricRegistry.meter(MetricUtils.metricName(PREFIX, TRANSLOG_SHARD_RATE, params)).mark();
        metricRegistry.meter(MetricUtils.metricName(PREFIX, LAST_SYNCED_GLOBAL_CHECKPOINT, params)).mark(esGetChangesResponse.getLastSyncedGlobalCheckpoint());
        settableGauge.setValue(System.currentTimeMillis());
        batchSize.setValue((long)translogChanges.getTranslogs().size());
    }

    public void recordSourceSeqNoMetrics(EsGetTranslogChangesResponse esGetChangesResponse, GetTranslogChangesRequest request){
        String seqNoMetricName = MetricUtils.metricName(PREFIX,  LAST_SYNCED_GLOBAL_CHECKPOINT_VALUE, replicatorClusterInfo.getName(), request.getIndexName(), request.getShardId());

        DefaultSettableGauge<Long> gauge = defaultSettableGaugeMap.computeIfAbsent(seqNoMetricName,
                k -> this.metricRegistry.register(seqNoMetricName, new DefaultSettableGauge<>(esGetChangesResponse.getLastSyncedGlobalCheckpoint())));

        gauge.setValue(esGetChangesResponse.getLastSyncedGlobalCheckpoint());
    }

    public void recordRetentionLeaseRenewal(@NonNull final String indexName, final int shardId, final long sequenceNumber) {
        final String seqNoMetricName = MetricUtils.metricName(PREFIX, RETENTION_LEASE_RENEWAL_SEQ_NO, replicatorClusterInfo.getName(), indexName, shardId);
        final DefaultSettableGauge<Long> gauge = defaultSettableGaugeMap.computeIfAbsent(seqNoMetricName,
                k -> this.metricRegistry.register(seqNoMetricName, new DefaultSettableGauge<>(sequenceNumber)));
        gauge.setValue(sequenceNumber);
    }
}
