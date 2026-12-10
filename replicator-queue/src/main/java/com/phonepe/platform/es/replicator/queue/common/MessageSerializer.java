package com.phonepe.platform.es.replicator.queue.common;

public interface MessageSerializer<T> {
    byte[] serialize(T value);
}
