package com.phonepe.plaftorm.es.replicator.commons.job;

public abstract class LongRunningJob implements Job<Void> {

    @Override
    public Void execute(final JobContext<Void> context, final JobResponseCombiner<Void> responseCombiner) {
        while (!(context.isCancelled() || context.isStopped())) {
            execute();
        }

        return null;
    }

    public abstract void execute();
}
