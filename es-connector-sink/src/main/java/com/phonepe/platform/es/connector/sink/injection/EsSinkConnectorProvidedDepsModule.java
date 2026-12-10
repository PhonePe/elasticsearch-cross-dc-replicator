package com.phonepe.platform.es.connector.sink.injection;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.AbstractModule;
import com.phonepe.plaftorm.es.replicator.commons.cluster.LeaderElector;
import com.phonepe.plaftorm.es.replicator.commons.cluster.ReplicationClusterController;
import com.phonepe.plaftorm.es.replicator.commons.queue.MessageQueueConsumer;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.sink.SinkConnectorConfig;
import com.phonepe.platform.es.connector.sink.factories.TranslogChangesQueueConsumerFactory;
import com.phonepe.platform.es.replicator.models.metadata.Metadata;

public abstract class EsSinkConnectorProvidedDepsModule extends AbstractModule {

    protected abstract MessageQueueConsumer<Metadata> provideMetadataMessagesConsumer();

    protected abstract ESClient provideFollowerEsClient();

    protected abstract ESClient provideSourceEsClient();

    protected abstract ReplicationClusterController replicationClusterController();

    protected abstract LeaderElector leaderElector();

    protected abstract TranslogChangesQueueConsumerFactory provideTranslogChangesQueueConsumerFactory();

    protected abstract SinkConnectorConfig provideSinkConnectorConfig();

    protected abstract ObjectMapper provideObjectMapper();
}
