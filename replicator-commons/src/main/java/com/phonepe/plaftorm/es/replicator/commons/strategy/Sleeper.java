package com.phonepe.plaftorm.es.replicator.commons.strategy;

/**
 * Interface for thread sleeping operations.
 * This abstraction allows for easier testing by enabling mocking of sleep behavior.
 */
public interface Sleeper {
    
    /**
     * Sleeps for the specified duration.
     * 
     * @param millis the duration to sleep in milliseconds
     * @throws InterruptedException if the current thread is interrupted
     */
    void sleep(long millis) throws InterruptedException;
    
    /**
     * Default implementation that delegates to Thread.sleep().
     */
    Sleeper DEFAULT = Thread::sleep;
}
