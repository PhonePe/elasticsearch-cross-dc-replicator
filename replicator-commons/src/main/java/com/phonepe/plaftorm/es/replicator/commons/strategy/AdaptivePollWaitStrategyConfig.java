package com.phonepe.plaftorm.es.replicator.commons.strategy;

import jakarta.validation.Valid;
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
public class AdaptivePollWaitStrategyConfig implements PollConfig {

    private double delayMultiplier;

    private int minSleepTimeInMs;

    private int maxSleepTimeInMs;

    @Valid
    @Builder.Default
    private BackoffRetryWaitConfig retryWaitConfig = new BackoffRetryWaitConfig();

    @Override
    public PollStrategyType strategyType() {
        return PollStrategyType.ADAPTIVE;
    }

    @Override
    public <T> T accept(final PollConfigVisitor<T> visitor) {
        return visitor.visit(this);
    }
}
