package com.phonepe.platform.es.replicator.contrib.exceptions;

public class CheckpointFetchException extends RuntimeException {
    public CheckpointFetchException(String message, Throwable throwable) {
        super(message, throwable);
    }
}
