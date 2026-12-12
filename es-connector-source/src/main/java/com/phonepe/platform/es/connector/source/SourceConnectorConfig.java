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

package com.phonepe.platform.es.connector.source;

import com.phonepe.platform.es.connector.source.checkpoint.config.ReplicationCheckpointFlushStrategyConfig;
import com.phonepe.platform.es.connector.source.config.LargeTranslogCleanupConfig;
import com.phonepe.platform.es.connector.source.config.TasksConfig;
import jakarta.validation.Valid;
import lombok.*;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class SourceConnectorConfig {
    @NonNull
    private ReplicationCheckpointFlushStrategyConfig replicationCheckpointFlushStrategyConfig;

    @Valid
    @NonNull
    private TasksConfig tasksConfig;

    private String workerId;

    @Builder.Default
    private long offlineInstancePurgeAfterMs = 24 * 60 * 60 * 1000L;

    @Builder.Default
    private long purgeIntervalSeconds = 60 * 60L;

    @Builder.Default
    private long discrepancyCheckIntervalSeconds = 120L;

    @Builder.Default
    private int minimumQuorum = 3;

    @Valid
    @Builder.Default
    private LargeTranslogCleanupConfig largeTranslogCleanupConfig = LargeTranslogCleanupConfig.builder().build();
}
