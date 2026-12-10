package com.phonepe.platform.es.replication.plugin.actions.index;

import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.master.AcknowledgedResponse;

public class CreateIndexAction extends ActionType<AcknowledgedResponse> {

    public static final CreateIndexAction INSTANCE = new CreateIndexAction();
    public static final String ACTION_NAME = "indices:admin/index/create";

    private CreateIndexAction() {
        super(ACTION_NAME, AcknowledgedResponse::readFrom);
    }
}