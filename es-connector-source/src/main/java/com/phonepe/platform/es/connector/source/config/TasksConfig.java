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
