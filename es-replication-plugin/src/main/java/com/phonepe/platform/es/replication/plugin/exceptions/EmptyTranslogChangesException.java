package com.phonepe.platform.es.replication.plugin.exceptions;

public class EmptyTranslogChangesException extends RuntimeException {

    public EmptyTranslogChangesException(String message) {
        super(message);
    }
}
