package com.phonepe.plaftorm.es.replicator.commons.queue;

import java.util.List;

public interface MessageQueue<T> {
    QueueType type();
    WriteResult write(T message, String trackingContext);
    WriteResult writeBatch(List<T> messages, String trackingContext);
    void close();
    long getRetentionMs();
}
