package com.phonepe.plaftorm.es.replicator.commons.strategy;

public interface PollWaitStrategy {
    void waitForNextPoll() throws InterruptedException;

    void waitForNextPoll(int workCount) throws InterruptedException;

    /**
     * Wait strategy to be used when an exception occurs during polling.
     *
     * @param consecutiveFailures number of consecutive failures occurred, it should be greater than 1
     * @throws InterruptedException if thread is interrupted
     */
    void waitForNextPollOnException(int consecutiveFailures) throws InterruptedException;
}
