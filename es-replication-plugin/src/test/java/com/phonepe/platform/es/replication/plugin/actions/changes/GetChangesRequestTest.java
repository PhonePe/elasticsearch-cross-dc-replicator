package com.phonepe.platform.es.replication.plugin.actions.changes;

import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

public class GetChangesRequestTest extends AbstractWireSerializingTestCase<GetChangesRequest> {

    @Override
    protected Writeable.Reader<GetChangesRequest> instanceReader() {
        return GetChangesRequest::new;
    }

    @Override
    protected GetChangesRequest createTestInstance() {
        return new GetChangesRequest(
                new ShardId(new Index("test_index", "U123"), 0),
                0,
                32 * 1024 * 1024,
                2000,
                5 * 1024 * 1024,
                true
        );
    }
}