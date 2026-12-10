package com.phonepe.platform.es.replication.plugin.actions.replay;

import org.elasticsearch.action.ActionType;

public class ReplayChangesAction extends ActionType<ReplayChangesResponse> {
    public static final String ACTION_NAME =  "indices:data/write/plugins/replication/changes";
    public static final ReplayChangesAction INSTANCE = new ReplayChangesAction();
    public ReplayChangesAction() {
        super(ACTION_NAME, ReplayChangesResponse::new);
    }
}