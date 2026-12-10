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
