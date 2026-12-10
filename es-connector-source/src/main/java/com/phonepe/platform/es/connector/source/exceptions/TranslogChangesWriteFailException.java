package com.phonepe.platform.es.connector.source.exceptions;

public class TranslogChangesWriteFailException extends RuntimeException {
    public TranslogChangesWriteFailException(String message, Throwable cause) {
        super(message, cause);
    }
}