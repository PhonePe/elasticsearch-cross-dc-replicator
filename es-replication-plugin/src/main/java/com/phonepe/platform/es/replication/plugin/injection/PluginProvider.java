package com.phonepe.platform.es.replication.plugin.injection;

import com.phonepe.platform.es.replication.plugin.metrics.PluginMetrics;
import org.elasticsearch.common.inject.Provider;
import org.elasticsearch.common.inject.Singleton;


@Singleton
public class PluginProvider implements Provider<PluginMetrics> {

    private static final PluginMetrics pluginMetrics = new PluginMetrics();

    @Override
    public PluginMetrics get() {
        return pluginMetrics;
    }
}
