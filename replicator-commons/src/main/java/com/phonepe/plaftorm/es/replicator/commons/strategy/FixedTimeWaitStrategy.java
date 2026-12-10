package com.phonepe.plaftorm.es.replicator.commons.strategy;

import org.apache.commons.lang3.RandomUtils;

public class FixedTimeWaitStrategy implements PollWaitStrategy {

    private final FixedTimeWaitPollConfig config;
    private final Sleeper sleeper;

    public FixedTimeWaitStrategy(FixedTimeWaitPollConfig config) {
        this(config, Sleeper.DEFAULT);
    }

    public FixedTimeWaitStrategy(FixedTimeWaitPollConfig config, Sleeper sleeper) {
        this.config = config;
        this.sleeper = sleeper;
    }

    @Override
    public void waitForNextPoll() throws InterruptedException {
        sleeper.sleep(config.getMinSleepTimeInMs() + RandomUtils.nextInt(0, config.getJitterInMs())); //NOSONAR - jitter for scheduling delay, not security-sensitive
    }

    @Override
    public void waitForNextPoll(final int workCount) throws InterruptedException {
        waitForNextPoll();
    }

    @Override
    public void waitForNextPollOnException(final int consecutiveFailures) throws InterruptedException {
        waitForNextPoll();
    }
}
