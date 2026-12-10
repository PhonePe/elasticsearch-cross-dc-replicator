package com.phonepe.platform.es.connector.sink.processors.translog;

public interface TranslogChangesStreamProcessorFactory {
    TranslogChangesStreamProcessor create(String instanceId);
}
