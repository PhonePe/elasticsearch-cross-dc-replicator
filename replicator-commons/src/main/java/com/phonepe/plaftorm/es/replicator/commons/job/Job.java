package com.phonepe.plaftorm.es.replicator.commons.job;

/**
 *
 */
public interface Job<T> {

    String jobId();

    void cancel();

    T execute(
            JobContext<T> context,
            final JobResponseCombiner<T> responseCombiner);

    default boolean isBatch() {
        return false;
    }

    /** Indicates whether this job will be considered for shutdown cleanup */
    default boolean requiresShutdownCleanup() {
        return false;
    }

    /** Cleanup resources held by this job **/
    default void cleanup() {
        // no-op
    }
}
