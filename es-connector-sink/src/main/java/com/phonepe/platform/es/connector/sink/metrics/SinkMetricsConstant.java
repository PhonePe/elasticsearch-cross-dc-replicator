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

import lombok.experimental.UtilityClass;

@UtilityClass
public class SinkMetricsConstant {

    public static final String PREFIX = "es.replicator.sink";
    public static final String TRANSLOG_APPLY_TIME = "%s.translog.apply.time";
    public static final String TRANSLOG_BATCH_SIZE = "%s.translog.batch.size";
    public static final String TRANSLOG_BYTES_COUNT = "%s.%s.%s.translog.shard.bytes.count";
    public static final String TRANSLOG_FETCH_BYTES = "%s.%s.%s.translog.shard.fetch.rate";
    public static final String TRANSLOG_CONSUMPTION = "%s.%s.%s.translog.shard.consumption";
    public static final String TRANSLOG_REPLAY_SQM = "%s.%s.%s.translog.replay.shard.sqm";
    public static final String TRANSLOG_REPLAY_SQL = "%s.%s.%s.translog.replay.shard.sql";
    public static final String TRANSLOG_REPLAY_SQG = "%s.%s.%s.translog.last.synced.global.checkpoint";
}
