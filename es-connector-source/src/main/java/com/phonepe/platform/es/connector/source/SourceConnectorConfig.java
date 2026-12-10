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
