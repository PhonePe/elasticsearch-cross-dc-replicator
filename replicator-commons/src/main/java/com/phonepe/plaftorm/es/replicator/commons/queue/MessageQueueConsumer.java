package com.phonepe.plaftorm.es.replicator.commons.queue;

import java.util.function.BiConsumer;
import java.util.function.Consumer;

public interface MessageQueueConsumer<T> {
    void registerHandler(Consumer<T> message);
    void registerExceptionHandler(BiConsumer<T, Exception> messageExceptionHandler);

    void startConsumer() throws Exception;

    void stopConsumer() throws Exception;

}
