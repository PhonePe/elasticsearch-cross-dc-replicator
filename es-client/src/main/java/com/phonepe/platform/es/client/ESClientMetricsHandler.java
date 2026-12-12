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

package com.phonepe.platform.es.client;


import com.codahale.metrics.DefaultSettableGauge;
import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.SettableGauge;
import com.phonepe.plaftorm.es.replicator.commons.utils.MetricUtils;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import org.elasticsearch.client.Response;
import org.elasticsearch.common.inject.Inject;
import org.elasticsearch.common.inject.Singleton;

import static com.phonepe.platform.es.client.ESMetricConstants.*;

@Singleton
public class ESClientMetricsHandler {

    private final MetricRegistry metricRegistry;
    private final SettableGauge<Long> lastIndexCreationTime;
    private final ReplicatorClusterInfo replicatorClusterInfo;

    private final SettableGauge<Long> lastMappingCreationTime;
    private final SettableGauge<Long> lastSettingChangeTime;
    private final SettableGauge<Long> lastAliasChangeTime;
    private final SettableGauge<Long> lastShardReplayTime;

    @Inject
    public ESClientMetricsHandler(MetricRegistry metricRegistry,
                                  ReplicatorClusterInfo replicatorClusterInfo) {
        this.metricRegistry = metricRegistry;
        this.replicatorClusterInfo = replicatorClusterInfo;
        lastIndexCreationTime = new DefaultSettableGauge<>();
        lastMappingCreationTime = new DefaultSettableGauge<>();
        lastSettingChangeTime = new DefaultSettableGauge<>();
        lastAliasChangeTime = new DefaultSettableGauge<>();
        lastShardReplayTime = new DefaultSettableGauge<>();

        String clusterName = replicatorClusterInfo.getName();
        metricRegistry.register(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + clusterName, LAST_INDEX_CREATION_TIME), lastIndexCreationTime);
        metricRegistry.register(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + clusterName, LAST_MAPPING_CREATION_TIME), lastMappingCreationTime);
        metricRegistry.register(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + clusterName, LAST_SETTING_UPDATE_TIME), lastSettingChangeTime);
        metricRegistry.register(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + clusterName, LAST_ALIAS_UPDATE_TIME), lastAliasChangeTime);
        metricRegistry.register(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + clusterName, LAST_SHARD_REPLAY_TIME), lastShardReplayTime);
    }

    public void recordGetIndexAndShardsMetadataMetrics(long totalTimeTaken){
        metricRegistry.meter( MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), GET_INDEX_METADATA_POLLING)).mark();
        metricRegistry.histogram(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), GET_INDEX_METADATA_DURATION)).update(totalTimeTaken);
    }


    public void recordGetShardTranslogsMetrics(Response response, long totalTimeTaken){
        metricRegistry.meter(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), GET_SHARDS_CHANGES_POLLING)).mark();
        metricRegistry.histogram(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), GET_SHARDS_CHANGES_CONTENT_LENGTH)).update(response.getEntity().getContentLength());
        metricRegistry.histogram(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), GET_SHARDS_CHANGES_DURATION)).update(totalTimeTaken);
    }

    public void recordReplayShardChangesMetrics(long startTime, long endTime){
        metricRegistry.meter(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), REPLAY_SHARD_CHANGES_POLLING)).mark();
        metricRegistry.histogram(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), REPLAY_SHARD_CHANGES_DURATION)).update(endTime - startTime);
        lastShardReplayTime.setValue(endTime);
    }

    public void recordFetchAndReplayShardChangesMetrics(long startTime, long endTime){
        metricRegistry.meter(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), FETCH_AND_REPLAY_SHARD_CHANGES_POLLING)).mark();
        metricRegistry.histogram(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), FETCH_AND_REPLAY_SHARD_CHANGES_DURATION)).update(endTime - startTime);
        lastShardReplayTime.setValue(endTime);
    }

    public void recordGetMappingMetrics(long totalTimeTaken){
        metricRegistry.meter(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), GET_MAPPING_POLLING)).mark();
        metricRegistry.histogram(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), GET_MAPPING_DURATION)).update(totalTimeTaken);
    }

    public void recordCreateMappingMetrics(long startTime, long endTime){
        metricRegistry.meter(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), CREATE_MAPPING_POLLING)).mark();
        metricRegistry.histogram(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), CREATE_MAPPING_DURATION)).update(endTime-startTime);
        lastMappingCreationTime.setValue(endTime);
    }

    public void recordUpdateSettingMetrics(long startTime, long endTime){
        metricRegistry.meter(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), UPDATE_SETTING)).mark();
        metricRegistry.histogram(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), UPDATE_SETTING_DURATION)).update(endTime-startTime);
        lastSettingChangeTime.setValue(endTime);
    }

    public void recordUpdateAliasMetrics(long startTime, long endTime){
        metricRegistry.meter(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), UPDATE_ALIAS)).mark();
        metricRegistry.histogram(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), UPDATE_ALIAS_DURATION)).update(endTime-startTime);
        lastAliasChangeTime.setValue(endTime);
    }

    public void recordCreateIndexMetrics(long startTime, long endTime){
        metricRegistry.meter(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), CREATE_INDEX)).mark();
        metricRegistry.histogram(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), CREATE_INDEX_DURATION)).update(endTime-startTime);
        lastIndexCreationTime.setValue(endTime);
    }

    public void recordGetAllIndicesCheckpointMetrics(long startTime, long endTime){
        metricRegistry.histogram(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), GET_INDEX_CHECKPOINT_DURATION)).update(endTime-startTime);
    }

    public void recordStoreLargeTranslogMetrics(long startTime, long endTime){
        metricRegistry.meter(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), STORE_LARGE_TRANSLOG)).mark();
        metricRegistry.histogram(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), STORE_LARGE_TRANSLOG_DURATION)).update(endTime - startTime);
    }

    public void recordDeleteDocumentMetrics(long startTime, long endTime){
        metricRegistry.meter(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), DELETE_DOCUMENT)).mark();
        metricRegistry.histogram(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), DELETE_DOCUMENT_DURATION)).update(endTime - startTime);
    }

    public void recordGetLargeTranslogMetrics(Response response, long startTime, long endTime){
        metricRegistry.meter(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), GET_LARGE_TRANSLOG)).mark();
        metricRegistry.histogram(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), GET_LARGE_TRANSLOG_CONTENT_LENGTH)).update(response.getEntity().getContentLength());
        metricRegistry.histogram(MetricUtils.metricName(BASE_METRIC_NAME_PREFIX + replicatorClusterInfo.getName(), GET_LARGE_TRANSLOG_DURATION)).update(endTime - startTime);
    }
}
