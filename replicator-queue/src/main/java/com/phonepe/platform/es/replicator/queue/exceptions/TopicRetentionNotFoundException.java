package com.phonepe.platform.es.replicator.queue.exceptions;

public class TopicRetentionNotFoundException extends RuntimeException {
    public TopicRetentionNotFoundException(final String message) {
        super(message);
    }
}

