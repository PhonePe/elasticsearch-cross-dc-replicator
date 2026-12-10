package com.phonepe.platform.es.replicator.models.leases;

import org.elasticsearch.cluster.ClusterModule;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.xcontent.LoggingDeprecationHandler;
import org.elasticsearch.xcontent.*;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;

class AddOrRenewRetentionLeaseRequestTest {

    @Test
    void testToXContent() throws IOException {
        AddOrRenewRetentionLeaseRequest req = AddOrRenewRetentionLeaseRequest.builder()
                .indexUUID("ixsdfs")
                .indexName("test")
                .clusterId("clusterId")
                .retainingSequenceNumber(123)
                .shardId(1)
                .build();
        XContentBuilder builder = XContentFactory.jsonBuilder();
        req.toXContent(builder, ToXContent.EMPTY_PARAMS);
        BytesReference data = BytesReference.bytes(builder);

        XContent xContent = XContentFactory.xContent(XContentType.JSON);
        XContentParser parser = createParser(xContent, data);

        AddOrRenewRetentionLeaseRequest deser = AddOrRenewRetentionLeaseRequest.fromXContent(parser);
        XContentBuilder builder2 = XContentFactory.jsonBuilder();
        deser.toXContent(builder2, ToXContent.EMPTY_PARAMS);
        assertEquals(req, deser);
    }

    protected final XContentParser createParser(XContent xContent, BytesReference data) throws IOException {
        return xContent.createParser(this.xContentRegistry(), LoggingDeprecationHandler.INSTANCE, data.streamInput());
    }

    protected NamedXContentRegistry xContentRegistry() {
        return new NamedXContentRegistry(ClusterModule.getNamedXWriteables());
    }
}