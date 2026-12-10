package com.phonepe.platform.es.connector.source.exceptions;

/**
 * Exception thrown shard checkpoint flush registry is missing.
 */
public class CheckpointFlushStrategyMissingException extends RuntimeException {

    public CheckpointFlushStrategyMissingException(String message) {
        super(message);
    }

}