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
                2000,
                32 * 1024 * 1024,
                5 * 1024 * 1024
        );
    }

    @Override
    protected GetChangesRequest mutateInstance(GetChangesRequest getChangesRequest) {
        return new GetChangesRequest(
                new ShardId(
                        new Index(getChangesRequest.getShardId().getIndexName() + "_mutated", "U123"),
                        getChangesRequest.getShardId().getId() + 1
                ),
                getChangesRequest.getFromSeqNo() + 1,
                getChangesRequest.getToSeqNo() + 1,
                32 * 1024 * 1024,
                5 * 1024 * 1024
        );
    }
}