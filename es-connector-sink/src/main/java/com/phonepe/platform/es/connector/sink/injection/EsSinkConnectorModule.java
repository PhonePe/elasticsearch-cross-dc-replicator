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

import com.google.inject.AbstractModule;
import com.google.inject.Provides;
import com.google.inject.assistedinject.FactoryModuleBuilder;
import com.phonepe.plaftorm.es.replicator.commons.interfaces.Lifecycle;
import com.phonepe.plaftorm.es.replicator.commons.job.JobExecutor;
import com.phonepe.platform.es.connector.sink.SinkConnectorConfig;
import com.phonepe.platform.es.connector.sink.config.ReplicationLagMonitorTaskConfig;
import com.phonepe.platform.es.connector.sink.managers.ReplicationManager;
import com.phonepe.platform.es.connector.sink.managers.impl.SinkReplicationManagerImpl;
import com.phonepe.platform.es.connector.sink.processors.translog.TranslogChangesStreamProcessor;
import com.phonepe.platform.es.connector.sink.processors.translog.TranslogChangesStreamProcessorFactory;

import javax.inject.Singleton;
import java.util.concurrent.Executors;

public class EsSinkConnectorModule extends AbstractModule {
    @Override
    protected void configure() {
        bind(ReplicationManager.class).to(SinkReplicationManagerImpl.class)
                .asEagerSingleton();
        install(new FactoryModuleBuilder()
                .implement(Lifecycle.class, TranslogChangesStreamProcessor.class)
                .build(TranslogChangesStreamProcessorFactory.class));
    }

    @Provides
    @Singleton
    public JobExecutor<Void> jobExecutor() {
        return new JobExecutor<>(Executors.newCachedThreadPool());
    }

    @Provides
    @Singleton
    public ReplicationLagMonitorTaskConfig provideReplicationLagMonitorTaskConfig(final SinkConnectorConfig sinkConnectorConfig) {
        return sinkConnectorConfig.getReplicationLagMonitorTaskConfig();
    }
}
