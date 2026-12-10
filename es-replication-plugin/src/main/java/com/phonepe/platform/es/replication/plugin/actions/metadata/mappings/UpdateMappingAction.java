package com.phonepe.platform.es.replication.plugin.actions.metadata.mappings;

import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.master.AcknowledgedResponse;

public class UpdateMappingAction extends ActionType<AcknowledgedResponse> {
    public static final UpdateMappingAction INSTANCE = new UpdateMappingAction();
    public static final String ACTION_NAME = "indices:admin/write/metadata/mapping/apply";

    public UpdateMappingAction() {
        super(ACTION_NAME, AcknowledgedResponse::readFrom);
    }
}
