/*
 *  Copyright (c) 2024 Original Author(s), PhonePe India Pvt. Ltd.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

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
