package com.phonepe.plaftorm.es.replicator.commons.strategy;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, include = JsonTypeInfo.As.EXISTING_PROPERTY, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = FixedTimeWaitPollConfig.class, name = "FIXED_TIME_WAIT"),
        @JsonSubTypes.Type(value = AdaptivePollWaitStrategyConfig.class, name = "ADAPTIVE"),
})
public interface PollConfig {
    PollStrategyType strategyType();

    <T> T accept(PollConfigVisitor<T> visitor);

    interface PollConfigVisitor<T> {
        T visit(FixedTimeWaitPollConfig config);

        T visit(AdaptivePollWaitStrategyConfig config);
    }
}
