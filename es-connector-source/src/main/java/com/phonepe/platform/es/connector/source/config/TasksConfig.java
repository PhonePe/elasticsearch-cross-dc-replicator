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

import jakarta.validation.Valid;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class TasksConfig {
    @Valid
    private ShardReplicationTaskConfig shardReplicationTaskConfig;

    @Valid
    private MetadataReplicationTaskConfig metadataReplicationTaskConfig;

    @Valid
    private AutoFollowTaskConfig autoFollowTaskConfig;

    @Valid
    private ShardRetentionLeaseMonitorTaskConfig shardRetentionLeaseMonitorTaskConfig;

    @Valid
    private ShardRetentionLeaseRenewalTaskConfig shardRetentionLeaseRenewalTaskConfig;

    @Valid
    private IndexReplicationPattern indexPattern;
}
