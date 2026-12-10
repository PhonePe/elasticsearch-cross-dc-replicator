package com.phonepe.platform.es.replication.plugin.injection;

import org.elasticsearch.common.inject.AbstractModule;
import org.elasticsearch.common.inject.Provides;
import org.elasticsearch.common.inject.Singleton;

public class ReplicationPluginModule extends AbstractModule {

    @Override
    protected void configure() {
        requestStaticInjection(Dependencies.class);
    }

    @Provides
    @Singleton
    public PluginProvider getPluginProvider(){
        return new PluginProvider();
    }
}
