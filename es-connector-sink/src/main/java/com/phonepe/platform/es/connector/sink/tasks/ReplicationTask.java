package com.phonepe.platform.es.connector.sink.tasks;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.phonepe.plaftorm.es.replicator.commons.job.Job;
import com.phonepe.plaftorm.es.replicator.commons.job.JobContext;
import com.phonepe.plaftorm.es.replicator.commons.job.JobResponseCombiner;
import com.phonepe.platform.es.connector.sink.processors.translog.TranslogChangesStreamProcessorManager;
import com.phonepe.platform.es.replicator.models.exceptions.ReplicatorError;
import com.phonepe.platform.es.replicator.models.exceptions.ReplicatorErrorCode;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Singleton
public class ReplicationTask implements Job<Void> {
    private final TranslogChangesStreamProcessorManager translogChangesStreamProcessorManager;

    @Inject
    public ReplicationTask(final TranslogChangesStreamProcessorManager translogChangesStreamProcessorManager) {
        this.translogChangesStreamProcessorManager = translogChangesStreamProcessorManager;
    }

    @Override
    public String jobId() {
        return this.getClass().getSimpleName();
    }

    @Override
    public void cancel() {
        try {
            translogChangesStreamProcessorManager.stop();
            log.info("{} cancelled. Stopping change stream processing", this.getClass().getSimpleName());
        } catch (Exception e) {
            throw ReplicatorError.propagate(ReplicatorErrorCode.REPLICATION_TASK_STOP_ERROR, e);
        }
    }

    @Override
    public Void execute(final JobContext<Void> context, final JobResponseCombiner<Void> responseCombiner) {
        try {
            translogChangesStreamProcessorManager.start();

            while (!context.isStopped() || !context.isCancelled()) {
                Thread.sleep(5000);
            }

            this.cancel();

            log.info("Execution stopped of {}", this.getClass().getSimpleName());

            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw ReplicatorError.propagate(ReplicatorErrorCode.METADATA_HANDLER_STOP_ERROR, e);
        } catch (Exception e) {
            throw ReplicatorError.propagate(ReplicatorErrorCode.REPLICATION_TASK_START_ERROR, e);
        }
    }
}
