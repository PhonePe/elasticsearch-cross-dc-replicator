package com.phonepe.platform.es.connector.sink.tasks;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.phonepe.plaftorm.es.replicator.commons.job.Job;
import com.phonepe.plaftorm.es.replicator.commons.job.JobContext;
import com.phonepe.plaftorm.es.replicator.commons.job.JobResponseCombiner;
import com.phonepe.platform.es.connector.sink.processors.metadata.MetadataMessagesStreamProcessor;
import com.phonepe.platform.es.replicator.models.exceptions.ReplicatorError;
import com.phonepe.platform.es.replicator.models.exceptions.ReplicatorErrorCode;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Singleton
public class MetadataHandlerTask implements Job<Void> {
    private final MetadataMessagesStreamProcessor metadataMessagesStreamProcessor;

    @Inject
    public MetadataHandlerTask(final MetadataMessagesStreamProcessor metadataMessagesStreamProcessor) {
        this.metadataMessagesStreamProcessor = metadataMessagesStreamProcessor;
    }

    @Override
    public String jobId() {
        return this.getClass().getSimpleName();
    }

    @Override
    public void cancel() {
        try {
            metadataMessagesStreamProcessor.stop();
        } catch (Exception e) {
            throw ReplicatorError.propagate(ReplicatorErrorCode.METADATA_HANDLER_STOP_ERROR, e);
        }
    }

    @Override
    public Void execute(final JobContext<Void> context, final JobResponseCombiner<Void> responseCombiner) {
        try {
            metadataMessagesStreamProcessor.start();

            while (!context.isStopped() || !context.isCancelled()) {
                // keep running this thread until the context is stopped or cancelled
                Thread.sleep(5000);
            }

            // cancel this task which stops the metadata stream processor
            this.cancel();

            log.info("Execution stopped of {}", this.getClass().getSimpleName());

            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw ReplicatorError.propagate(ReplicatorErrorCode.METADATA_HANDLER_STOP_ERROR, e);
        } catch (Exception e) {
            throw ReplicatorError.propagate(ReplicatorErrorCode.METADATA_HANDLER_STOP_ERROR, e);
        }
    }
}
