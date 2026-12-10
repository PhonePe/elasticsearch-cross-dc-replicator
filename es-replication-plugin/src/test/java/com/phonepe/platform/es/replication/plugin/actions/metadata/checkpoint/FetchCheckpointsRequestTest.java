package com.phonepe.platform.es.replication.plugin.actions.metadata.checkpoint;

import java.io.IOException;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

public class FetchCheckpointsRequestTest extends AbstractWireSerializingTestCase<FetchCheckpointsRequest> {

    @Override
    protected Writeable.Reader<FetchCheckpointsRequest> instanceReader() {
        return FetchCheckpointsRequest::new;
    }

    @Override
    protected FetchCheckpointsRequest createTestInstance() {
        return new FetchCheckpointsRequest(
                new String[]{"test-index"},
                IndicesOptions.strictSingleIndexNoExpandForbidClosed(),
                null);
    }

    @Override
    protected FetchCheckpointsRequest mutateInstance(FetchCheckpointsRequest fetchCheckpointsRequest)
            throws IOException {
        return null;
    }
}