package com.phonepe.platform.es.replication.plugin.actions.settings;


import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.master.AcknowledgedResponse;

public class UpdateSettingAction extends ActionType<AcknowledgedResponse> {

    public static final UpdateSettingAction INSTANCE = new UpdateSettingAction();
    public static final String ACTION_NAME = "indices:admin/write/settings/update";

    private UpdateSettingAction() {
        super(ACTION_NAME, AcknowledgedResponse::readFrom);
    }
}
