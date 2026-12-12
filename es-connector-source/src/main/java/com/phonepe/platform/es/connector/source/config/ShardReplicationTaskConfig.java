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

package com.phonepe.platform.es.connector.source.config;

import com.phonepe.plaftorm.es.replicator.commons.strategy.PollConfig;
import jakarta.validation.Valid;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class ShardReplicationTaskConfig {

    @Builder.Default
    private long maxBatchSizeInBytes = (long) 32 * 1024 * 1024; // 32 MB

    private int perPollRecordsFetchSize;

    @Valid
    private PollConfig pollConfig;
    @Builder.Default
    private TranslogBatchFragmentationConfig translogBatchFragmentationConfig = new TranslogBatchFragmentationConfig(false, (long) 1024 * 1024);
    private boolean legacyTranslogSupportEnabled = false;
    private boolean pullBasedReplicationEnabled = false;
    @Builder.Default
    private String largeTranslogIndexName = ".replication.large.translogs";
}
