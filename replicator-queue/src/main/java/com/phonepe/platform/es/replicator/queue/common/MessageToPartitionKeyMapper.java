package com.phonepe.platform.es.replicator.queue.common;

@FunctionalInterface
public interface MessageToPartitionKeyMapper<T> {
    String toPartitionKey(T message);
}
