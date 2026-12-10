package com.phonepe.platform.es.replicator.queue.exceptions;

public class MessagePublishFailedException extends RuntimeException {
    public MessagePublishFailedException(String message, final Throwable cause) {
        super(message, cause);
    }

}
