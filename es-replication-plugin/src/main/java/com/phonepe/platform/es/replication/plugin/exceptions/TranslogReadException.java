package com.phonepe.platform.es.replication.plugin.exceptions;

import org.elasticsearch.ElasticsearchException;

public class TranslogReadException extends ElasticsearchException {

    public TranslogReadException(final String msg, final Throwable cause, final Object... args) {
        super(msg, cause, args);
    }
}
