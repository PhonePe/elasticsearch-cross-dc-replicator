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
