package com.phonepe.plaftorm.es.replicator.commons.strategy;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 
 */
@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class FixedTimeWaitPollConfig implements PollConfig {
    private int jitterInMs;
    private int minSleepTimeInMs;
    @Override
    public PollStrategyType strategyType() {
        return PollStrategyType.FIXED_TIME_WAIT;
    }

    @Override
    public <T> T accept(final PollConfigVisitor<T> visitor) {
        return visitor.visit(this);
    }
}
