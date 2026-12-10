package com.phonepe.platform.es.replicator.contrib.exceptions;

public class QuorumNotMetException extends RuntimeException {
    public QuorumNotMetException(String message) {
        super(message);
    }
}

