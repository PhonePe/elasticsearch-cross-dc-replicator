package com.phonepe.platform.es.replication.plugin.actions.metadata.checkpoint;

import org.elasticsearch.action.ActionType;

public class FetchCheckpointsAction extends ActionType<FetchCheckpointsResponse> {
    public static final FetchCheckpointsAction INSTANCE = new FetchCheckpointsAction();
    public static final String ACTION_NAME = "cluster:admin/replication/metadata/checkpoints/fetch";

    public FetchCheckpointsAction() {
        super(ACTION_NAME, FetchCheckpointsResponse::new);
    }
}
