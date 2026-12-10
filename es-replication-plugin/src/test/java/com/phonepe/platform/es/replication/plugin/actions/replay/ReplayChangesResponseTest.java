package com.phonepe.platform.es.replication.plugin.actions.replay;

import com.phonepe.platform.es.replicator.models.ErrorCode;
import org.elasticsearch.action.support.replication.ReplicationResponse;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

public class ReplayChangesResponseTest extends AbstractWireSerializingTestCase<ReplayChangesResponse> {

    @Override
    protected Writeable.Reader<ReplayChangesResponse> instanceReader() {
        return ReplayChangesResponse::new;
    }

    @Override
    protected ReplayChangesResponse createTestInstance() {
        ReplayChangesResponse response = new ReplayChangesResponse();
        response.setLastSuccessfulSeqNo(0);
        response.setSuccess(false);
        response.setErrorCode(ErrorCode.MAPPING_UPDATE_REQUIRED);
        response.setShardInfo(new ReplicationResponse.ShardInfo(1, 1));
        return response;
    }
}