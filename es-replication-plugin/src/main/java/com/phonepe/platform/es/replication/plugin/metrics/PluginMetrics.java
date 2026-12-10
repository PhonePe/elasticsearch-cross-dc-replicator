package com.phonepe.platform.es.replication.plugin.metrics;

import lombok.Data;

@Data
public class PluginMetrics {

    private ReplayChangesActionMetrics replayChangesActionMetrics;
    private FetchCheckPointActionMetrics fetchCheckPointActionMetrics;
    private FetchMetaDataActionMetrics fetchMetaDataActionMetrics;
    private FetchChangesActionMetrics fetchChangesActionMetrics;
    private PluginOpsMetrics pluginOpsMetrics;

    public PluginMetrics(){
        this.fetchCheckPointActionMetrics = new FetchCheckPointActionMetrics();
        this.replayChangesActionMetrics = new ReplayChangesActionMetrics();
        this.fetchMetaDataActionMetrics = new FetchMetaDataActionMetrics();
        this.fetchChangesActionMetrics = new FetchChangesActionMetrics();
        this.pluginOpsMetrics = new PluginOpsMetrics();
    }
}

