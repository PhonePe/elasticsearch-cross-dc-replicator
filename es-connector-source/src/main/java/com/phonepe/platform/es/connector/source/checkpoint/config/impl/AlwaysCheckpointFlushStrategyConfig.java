package com.phonepe.platform.es.connector.source.checkpoint.config.impl;

import com.phonepe.platform.es.connector.source.checkpoint.CheckpointFlushStrategyType;
import com.phonepe.platform.es.connector.source.checkpoint.config.ReplicationCheckpointFlushStrategyConfig;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;


@Data
@NoArgsConstructor
@Builder
public class AlwaysCheckpointFlushStrategyConfig implements ReplicationCheckpointFlushStrategyConfig {
    @Override
    public CheckpointFlushStrategyType type() {
        return CheckpointFlushStrategyType.ALWAYS;
    }

    @Override
    public <T> T accept(final Visitor<T> visitor) {
        return visitor.visit(this);
    }
}
