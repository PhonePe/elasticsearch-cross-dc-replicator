package com.phonepe.platform.es.connector.source.checkpoint.config.impl;

import com.phonepe.platform.es.connector.source.checkpoint.CheckpointFlushStrategyType;
import com.phonepe.platform.es.connector.source.checkpoint.config.ReplicationCheckpointFlushStrategyConfig;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;


@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class FlushPeriodicallyStrategyConfig implements ReplicationCheckpointFlushStrategyConfig {
    private long intervalInSecs;

    @Override
    public CheckpointFlushStrategyType type() {
        return CheckpointFlushStrategyType.PERIODIC;
    }

    @Override
    public <T> T accept(final Visitor<T> visitor) {
        return visitor.visit(this);
    }
}
