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


import org.elasticsearch.action.ActionType;

public class PluginStatsAction  extends ActionType<PluginStatsResponse> {
    public static final String ACTION_NAME =  "cluster:monitor/read/plugin/stats";
    public static final PluginStatsAction INSTANCE = new PluginStatsAction();

    public PluginStatsAction() {
        super(ACTION_NAME, PluginStatsResponse::new);
    }

}

