package com.phonepe.platform.es.connector.sink.exceptions;

public class TokenEncryptionFailedException extends RuntimeException {

    public TokenEncryptionFailedException(String message, Throwable cause) {
        super(message, cause);
    }
}