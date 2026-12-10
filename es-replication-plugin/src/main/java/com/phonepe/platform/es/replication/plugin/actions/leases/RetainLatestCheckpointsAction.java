package com.phonepe.platform.es.replication.plugin.actions.leases;

import org.elasticsearch.action.ActionType;

public class RetainLatestCheckpointsAction extends ActionType<RetainLatestCheckpointsResponse> {
    public static final RetainLatestCheckpointsAction INSTANCE = new RetainLatestCheckpointsAction();
    public static final String ACTION_NAME = "indices:admin/replication/checkpoints/retain";

    public RetainLatestCheckpointsAction() {
        super(ACTION_NAME, RetainLatestCheckpointsResponse::new);
    }
}
