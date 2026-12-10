package com.phonepe.platform.es.connector.sink.processors.metadata;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Inject;
import com.phonepe.plaftorm.es.replicator.commons.interfaces.Lifecycle;
import com.phonepe.plaftorm.es.replicator.commons.queue.MessageQueueConsumer;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.sink.SinkConnectorConfig;
import com.phonepe.platform.es.connector.sink.events.SinkEventsPublisher;
import com.phonepe.platform.es.replicator.models.metadata.Metadata;
import com.phonepe.platform.es.replicator.models.metadata.MetadataVisitor;
import com.phonepe.platform.es.replicator.models.metadata.impl.IndexMetadata;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class MetadataMessagesStreamProcessor implements Lifecycle {
    private final MessageQueueConsumer<Metadata> metadataMessageQueueConsumer;
    private final IndexMetadataMessageHandler indexMetadataMessageHandler;
    private final SinkEventsPublisher sinkEventsPublisher;

    @Inject
    public MetadataMessagesStreamProcessor(final MessageQueueConsumer<Metadata> metadataMessageQueueConsumer,
                                           final ESClient followerEsClient,
                                           final ObjectMapper objectMapper,
                                           final SinkEventsPublisher sinkEventsPublisher,
                                           final SinkConnectorConfig sinkConnectorConfig) {
        this.metadataMessageQueueConsumer = metadataMessageQueueConsumer;
        this.indexMetadataMessageHandler = new IndexMetadataMessageHandler(followerEsClient, sinkEventsPublisher,objectMapper, sinkConnectorConfig);
        this.sinkEventsPublisher = sinkEventsPublisher;
    }

    private void handleMetadataMessage(Metadata metadata) {
        log.info("Received metadata message to process: {}", metadata);
        metadata.accept((MetadataVisitor<Void>) sourceIndexMetadata -> {
            indexMetadataMessageHandler.handle(sourceIndexMetadata);
            return null;
        });
    }

    @Override
    public void start() throws Exception {
        metadataMessageQueueConsumer.registerHandler(this::handleMetadataMessage);
        metadataMessageQueueConsumer.registerExceptionHandler(this::handleException);
        metadataMessageQueueConsumer.startConsumer();
    }

    private void handleException(Metadata metadata, Exception exception) {
        sinkEventsPublisher.fireExceptionEvent(metadata, exception);
    }

    @Override
    public void stop() throws Exception {
        metadataMessageQueueConsumer.stopConsumer();
    }
}
