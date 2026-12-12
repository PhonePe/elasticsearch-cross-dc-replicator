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

import lombok.experimental.UtilityClass;

@UtilityClass
public class SourceMetricsConstants {

    public static final String PREFIX = "es.replicator.source";
    public static final String TRANSLOG_PUSH_TIME = "%s.translog.last.push.time";
    public static final String TRANSLOG_SHARD_BATCH_SIZE = "%s.translog.batch.size";
    public static final String LAST_SYNCED_GLOBAL_CHECKPOINT = "%s.%s.%s.translog.last.synced.global.checkpoint.rate";
    public static final String LAST_SYNCED_GLOBAL_CHECKPOINT_VALUE = "%s.%s.%s.translog.last.synced.global.checkpoint";
    public static final String TRANSLOG_SHARD_BYTES_COUNT = "%s.%s.%s.translog.bytes.count";
    public static final String TRANSLOG_SHARD_FETCH_SIZE = "%s.%s.%s.translog.fetch.rate";
    public static final String TRANSLOG_SHARD_PUSH_DURATION = "%s.%s.%s.translog.push.timetaken";
    public static final String TRANSLOG_SHARD_RATE = "%s.%s.%s.translog.queue.push";
    public static final String RETENTION_LEASE_RENEWAL_SEQ_NO = "%s.%s.%s.retention.lease.renewal.seqno";
}