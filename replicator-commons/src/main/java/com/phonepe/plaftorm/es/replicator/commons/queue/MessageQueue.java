package com.phonepe.plaftorm.es.replicator.commons.queue;

import java.util.List;

public interface MessageQueue<T> {
    QueueType type();
    WriteResult write(T message, String trackingContext) throws Exception;
    WriteResult writeBatch(List<T> messages, String trackingContext) throws Exception;
    void close();
    long getRetentionMs();
}
