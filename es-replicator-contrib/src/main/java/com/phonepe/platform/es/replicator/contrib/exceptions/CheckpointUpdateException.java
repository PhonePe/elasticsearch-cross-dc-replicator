package com.phonepe.platform.es.replicator.contrib.exceptions;

public class CheckpointUpdateException extends RuntimeException {
    public CheckpointUpdateException(String message) {
        super(message);
    }

    public CheckpointUpdateException(String message, Throwable cause) {
        super(message, cause);
    }
}

