package com.phonepe.platform.es.replication.plugin.actions.metadata.indices;

import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

public class GetIndexAndShardsMetadataRequestTest extends AbstractWireSerializingTestCase<GetIndexAndShardsMetadataRequest> {

    @Override
    protected Writeable.Reader<GetIndexAndShardsMetadataRequest> instanceReader() {
        return GetIndexAndShardsMetadataRequest::new;
    }

    @Override
    protected GetIndexAndShardsMetadataRequest createTestInstance() {
        return new GetIndexAndShardsMetadataRequest("test-index","UUID1");
    }
}