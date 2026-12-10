package com.phonepe.plaftorm.es.replicator.commons.lifecycle;

public class ManagedComponentExecutionError extends RuntimeException {
    public ManagedComponentExecutionError(String message, Throwable throwable) {
        super(message, throwable);
    }
}
