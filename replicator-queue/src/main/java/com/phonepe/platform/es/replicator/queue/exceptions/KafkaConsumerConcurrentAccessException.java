package com.phonepe.platform.es.replicator.queue.exceptions;

public class KafkaConsumerConcurrentAccessException extends RuntimeException {
    public KafkaConsumerConcurrentAccessException(String message) {
        super(message);
    }
}

