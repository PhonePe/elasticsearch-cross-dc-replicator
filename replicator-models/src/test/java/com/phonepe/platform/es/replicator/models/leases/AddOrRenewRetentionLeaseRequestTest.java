/*
 *  Copyright (c) 2024 Original Author(s), PhonePe India Pvt. Ltd.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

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