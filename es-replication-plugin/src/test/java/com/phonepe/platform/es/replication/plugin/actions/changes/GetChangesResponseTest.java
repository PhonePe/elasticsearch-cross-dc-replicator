package com.phonepe.platform.es.replication.plugin.actions.changes;

import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;

public class GetChangesResponseTest extends AbstractWireSerializingTestCase<GetChangesResponse> {

    @Override
    protected Writeable.Reader<GetChangesResponse> instanceReader() {
        return GetChangesResponse::new;
    }

    @Override
    protected GetChangesResponse createTestInstance() {
        return new GetChangesResponse(
                Collections.singletonList(new Translog.Index("type", "id", 0, randomNonNegativeLong(),
                        randomNonNegativeLong(), "{}".getBytes(StandardCharsets.UTF_8), null, - 1)),
                        0,
                        10,
                        5,
                        List.of("a")
                );
    }
}