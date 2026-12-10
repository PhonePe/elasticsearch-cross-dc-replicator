package com.phonepe.platform.es.connector.source.exceptions;

public class EpochFencedException extends RuntimeException {
    public EpochFencedException(String message) {
        super(message);
    }
}

