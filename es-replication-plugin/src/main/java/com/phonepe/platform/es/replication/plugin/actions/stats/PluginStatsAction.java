package com.phonepe.platform.es.replication.plugin.actions.stats;


import org.elasticsearch.action.ActionType;

public class PluginStatsAction  extends ActionType<PluginStatsResponse> {
    public static final String ACTION_NAME =  "cluster:monitor/read/plugin/stats";
    public static final PluginStatsAction INSTANCE = new PluginStatsAction();

    public PluginStatsAction() {
        super(ACTION_NAME, PluginStatsResponse::new);
    }

}

