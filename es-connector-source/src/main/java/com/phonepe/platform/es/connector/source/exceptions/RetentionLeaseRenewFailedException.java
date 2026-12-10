package com.phonepe.platform.es.connector.source.exceptions;

/**
 * Exception thrown when retention lease renewal fails.
 */
public class RetentionLeaseRenewFailedException extends RuntimeException {

    public RetentionLeaseRenewFailedException(String message, Throwable cause) {
        super(message, cause);
    }

}