package com.phonepe.platform.es.replicator.queue.common;

@FunctionalInterface
public interface MessageDeserializer<T> {
    T deserialize(byte[] value);
}
