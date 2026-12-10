package com.phonepe.platform.es.replicator.queue.exceptions;

/**
 * Thrown when the {@code retention.ms} config for a Kafka topic cannot be resolved,
 * e.g. the broker is unreachable, the describe-configs call fails, or the topic
 * config could not be fetched.
 */
public class TopicRetentionResolutionException extends RuntimeException {
    public TopicRetentionResolutionException(final String message) {
        super(message);
    }

    public TopicRetentionResolutionException(final String message, final Throwable cause) {
        super(message, cause);
    }
}

