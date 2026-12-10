package com.phonepe.platform.es.connector.source.checkpoint.config;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.phonepe.platform.es.connector.source.checkpoint.CheckpointFlushStrategyType;
import com.phonepe.platform.es.connector.source.checkpoint.config.impl.AlwaysCheckpointFlushStrategyConfig;
import com.phonepe.platform.es.connector.source.checkpoint.config.impl.FlushPeriodicallyStrategyConfig;
import com.phonepe.platform.es.connector.source.checkpoint.config.impl.NOOPCheckpointFlushStrategyConfig;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, include = JsonTypeInfo.As.EXISTING_PROPERTY, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = FlushPeriodicallyStrategyConfig.class, name = "PERIODIC"),
        @JsonSubTypes.Type(value = NOOPCheckpointFlushStrategyConfig.class, name = "NOOP"),
        @JsonSubTypes.Type(value = NOOPCheckpointFlushStrategyConfig.class, name = "ALWAYS"),
})
public interface ReplicationCheckpointFlushStrategyConfig {
    CheckpointFlushStrategyType type();

    <T> T accept(Visitor<T> visitor);

    interface Visitor<T> {
        T visit(FlushPeriodicallyStrategyConfig config);

        T visit(NOOPCheckpointFlushStrategyConfig config);

        T visit(AlwaysCheckpointFlushStrategyConfig config);
    }
}
