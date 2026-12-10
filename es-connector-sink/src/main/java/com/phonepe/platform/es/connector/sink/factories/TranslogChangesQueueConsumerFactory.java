package com.phonepe.platform.es.connector.sink.factories;

import com.phonepe.plaftorm.es.replicator.commons.queue.MessageQueueConsumer;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;

@FunctionalInterface
public interface TranslogChangesQueueConsumerFactory {
    MessageQueueConsumer<TranslogChanges> create(String instanceId);
}
