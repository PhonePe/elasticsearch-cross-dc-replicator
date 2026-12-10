package com.phonepe.plaftorm.es.replicator.commons.strategy;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class AdaptivePollWaitStrategyImpl implements PollWaitStrategy {
    private static final int DEFAULT_WORK_COUNT = 10;

    private final AdaptivePollWaitStrategyConfig config;
    private final Sleeper sleeper;

    public AdaptivePollWaitStrategyImpl(final AdaptivePollWaitStrategyConfig config) {
        this(config, Sleeper.DEFAULT);
    }

    public AdaptivePollWaitStrategyImpl(final AdaptivePollWaitStrategyConfig config, final Sleeper sleeper) {
        this.config = config;
        this.sleeper = sleeper;
    }

    @Override
    public void waitForNextPoll() throws InterruptedException {
        waitForNextPoll(DEFAULT_WORK_COUNT);
    }

    @Override
    public void waitForNextPoll(final int workCount) throws InterruptedException {
        int sleepTime = getWaitTime(config.getMinSleepTimeInMs(), config.getMaxSleepTimeInMs(), config.getDelayMultiplier(),
                workCount);
        log.debug("Waiting for {}", sleepTime);
        sleeper.sleep(sleepTime);
    }

    private static int getWaitTime(int a, int b, double delayMultiplier, int workCount) {
        double delayFactor = delayMultiplier/(workCount + 1);
        int sleepRange = b - a;

        return a + (int)(sleepRange * delayFactor);
    }

    @Override
    public void waitForNextPollOnException(final int consecutiveFailures) throws InterruptedException {
        final long backoffTime = calculateBackoffTime(consecutiveFailures);
        log.error("Waiting for {} ms after {} consecutive failures", backoffTime, consecutiveFailures);
        sleeper.sleep(backoffTime);
    }

    private long calculateBackoffTime(final int consecutiveFailures) {
        final BackoffRetryWaitConfig backoffConfig = config.getRetryWaitConfig();
        final double exponent = consecutiveFailures - 1.0;
        final double baseBackoff = backoffConfig.getBaseBackoffTimeInMillis();
        final double multiplier = backoffConfig.getBackoffMultiplier();
        final long maxBackoffTime = backoffConfig.getMaxBackoffTimeInMillis();

        // Handle edge cases: consecutiveFailures <= 0 indicates integer overflow.
        // Return max backoff time as a safe fallback.
        if (consecutiveFailures <= 0) {
            return maxBackoffTime;
        }

        final double calculatedBackoff = baseBackoff * Math.pow(multiplier, exponent);

        // Overflow check: if calculatedBackoff is infinite or exceeds maxBackoffTime because of multiplication
        if (Double.isInfinite(calculatedBackoff) || calculatedBackoff > maxBackoffTime) {
            return maxBackoffTime;
        }

        return (long) calculatedBackoff;
    }

}
