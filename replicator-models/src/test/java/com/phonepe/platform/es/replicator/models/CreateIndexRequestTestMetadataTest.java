package com.phonepe.platform.es.replicator.models;

import org.elasticsearch.cluster.ClusterModule;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.xcontent.LoggingDeprecationHandler;
import org.elasticsearch.xcontent.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.util.HashMap;

class CreateIndexRequestTestMetadataTest {

    @Test
    void testToXContent() throws IOException {
        EsCreateIndexRequest request = EsCreateIndexRequest.builder()
                .indexName("mapingTest")
                .settings(new HashMap<>())
                .build();

        XContentBuilder builder = XContentFactory.jsonBuilder();
        request.toXContent(builder, ToXContent.EMPTY_PARAMS);

        BytesReference data = BytesReference.bytes(builder);

        XContent xContent = XContentFactory.xContent(XContentType.JSON);
        XContentParser parser = createParser(xContent, data);

        EsCreateIndexRequest deser = EsCreateIndexRequest.fromXContent(parser);
        XContentBuilder builder2 = XContentFactory.jsonBuilder();
        deser.toXContent(builder2, ToXContent.EMPTY_PARAMS);
        assertEquals(request, deser);
    }

    protected final XContentParser createParser(XContent xContent, BytesReference data) throws IOException {
        return xContent.createParser(this.xContentRegistry(), LoggingDeprecationHandler.INSTANCE, data.streamInput());
    }

    protected NamedXContentRegistry xContentRegistry() {
        return new NamedXContentRegistry(ClusterModule.getNamedXWriteables());
    }
}