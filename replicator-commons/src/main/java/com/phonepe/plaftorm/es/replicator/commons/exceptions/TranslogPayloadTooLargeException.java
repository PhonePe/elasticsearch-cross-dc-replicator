package com.phonepe.plaftorm.es.replicator.commons.exceptions;

public class TranslogPayloadTooLargeException extends RuntimeException {
    public TranslogPayloadTooLargeException(String message) {
        super(message);
    }
}