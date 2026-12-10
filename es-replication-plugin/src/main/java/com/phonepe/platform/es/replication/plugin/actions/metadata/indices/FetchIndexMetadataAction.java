package com.phonepe.platform.es.replication.plugin.actions.metadata.indices;

import org.elasticsearch.action.ActionType;

public class FetchIndexMetadataAction extends ActionType<FetchIndicesMetadataResponse> {
    public static final FetchIndexMetadataAction INSTANCE = new FetchIndexMetadataAction();
    public static final String ACTION_NAME = "indices:data/read/metadata/fetch";

    public FetchIndexMetadataAction() {
        super(ACTION_NAME, FetchIndicesMetadataResponse::new);
    }
}
