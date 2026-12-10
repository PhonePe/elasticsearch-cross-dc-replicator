package com.phonepe.platform.es.replication.plugin.actions.changes;

import org.elasticsearch.action.ActionType;

public class GetChangesAction extends ActionType<GetChangesResponse> {
    public static final GetChangesAction INSTANCE = new GetChangesAction();
    public static final String ACTION_NAME = "indices:data/read/plugins/replication/changes";

    public GetChangesAction() {
        super(ACTION_NAME, GetChangesResponse::new);
    }
}
