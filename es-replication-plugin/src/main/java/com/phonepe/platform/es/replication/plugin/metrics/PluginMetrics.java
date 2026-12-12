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

import lombok.Data;
import org.elasticsearch.common.inject.Singleton;

@Data
@Singleton
public class PluginMetrics {

    private ReplayChangesActionMetrics replayChangesActionMetrics;
    private FetchCheckPointActionMetrics fetchCheckPointActionMetrics;
    private FetchMetaDataActionMetrics fetchMetaDataActionMetrics;
    private FetchChangesActionMetrics fetchChangesActionMetrics;
    private PluginOpsMetrics pluginOpsMetrics;

    public PluginMetrics(){
        this.fetchCheckPointActionMetrics = new FetchCheckPointActionMetrics();
        this.replayChangesActionMetrics = new ReplayChangesActionMetrics();
        this.fetchMetaDataActionMetrics = new FetchMetaDataActionMetrics();
        this.fetchChangesActionMetrics = new FetchChangesActionMetrics();
        this.pluginOpsMetrics = new PluginOpsMetrics();
    }
}
