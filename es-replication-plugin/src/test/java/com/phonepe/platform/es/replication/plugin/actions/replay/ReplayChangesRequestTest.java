package com.phonepe.platform.es.replication.plugin.actions.replay;

import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

public class ReplayChangesRequestTest extends AbstractWireSerializingTestCase<ReplayChangesRequest> {

    @Override
    protected Writeable.Reader<ReplayChangesRequest> instanceReader() {
        return ReplayChangesRequest::new;
    }

    @Override
    protected ReplayChangesRequest createTestInstance() {
        return new ReplayChangesRequest(
                new ShardId("test_index", "test_indexUUID", 0),
                "test_index",
                Arrays.asList(new Translog.Index("type", "id", 0, randomNonNegativeLong(),
                        randomNonNegativeLong(), "{}".getBytes(StandardCharsets.UTF_8), null, -1) ),
                1);
    }
}