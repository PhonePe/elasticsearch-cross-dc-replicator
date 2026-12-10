package com.phonepe.platform.es.replication.plugin.exceptions;


public class InvalidCallbackURLException extends RuntimeException {

    public InvalidCallbackURLException(String message) {
        super(message);
    }

    public InvalidCallbackURLException(String message, Throwable cause) {
        super(message, cause);
    }
}
