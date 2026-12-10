package com.phonepe.platform.es.replication.plugin.actions.leases;

import java.io.IOException;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

public class RetainLatestCheckpointsRequestTest extends AbstractWireSerializingTestCase<RetainLatestCheckpointsRequest> {

    @Override
    protected Writeable.Reader<RetainLatestCheckpointsRequest> instanceReader() {
        return RetainLatestCheckpointsRequest::new;
    }

    @Override
    protected RetainLatestCheckpointsRequest createTestInstance() {
        return new RetainLatestCheckpointsRequest(new String[] {"test-index"},
                IndicesOptions.strictSingleIndexNoExpandForbidClosed(),
                null,
                "test-cluster-id");
    }

    @Override
    protected RetainLatestCheckpointsRequest mutateInstance(RetainLatestCheckpointsRequest retainLatestCheckpointsRequest)
            throws IOException {
        return new RetainLatestCheckpointsRequest(
                new String[] {"test-index-mutated"},
                IndicesOptions.strictSingleIndexNoExpandForbidClosed(),
                null,
                retainLatestCheckpointsRequest.getClusterId() + "_mutated"
        );
    }
}