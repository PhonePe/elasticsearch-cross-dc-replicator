package com.phonepe.plaftorm.es.replicator.commons.job;

/**
 * This will mimic an OR combiner
 */
public class VoidResponseCombiner extends AbstractJobResponseCombiner<Void> {
    public static final VoidResponseCombiner DEFAULT = new VoidResponseCombiner();
    @Override
    public void combine(Job<Void> job, Void newResponse) {
        // Intentional no-op: Void responses carry no value to accumulate or merge.
        // The result is always null, so combination logic is not applicable here.
    }

    @Override
    public Void current() {
        return null;
    }

    @Override
    public JobExecutionResult<Void> buildResult(final Job<Void> job) {
        return new JobExecutionResult<>(job, current(), super.failure.get(), super.cancelled.get());
    }
}
