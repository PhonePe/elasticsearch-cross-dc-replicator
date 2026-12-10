package com.phonepe.platform.es.replicator.queue.exceptions;

public class KafkaConsumerStartException extends RuntimeException {
    public KafkaConsumerStartException(String message, final Throwable cause) {
            super(message, cause);
        }
}
