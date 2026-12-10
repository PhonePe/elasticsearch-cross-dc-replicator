package com.phonepe.platform.es.replicator.queue.exceptions;

public class KafkaConsumerCommitFailureException extends RuntimeException {
    public KafkaConsumerCommitFailureException(String message, final Throwable cause) {
            super(message, cause);
        }
}
