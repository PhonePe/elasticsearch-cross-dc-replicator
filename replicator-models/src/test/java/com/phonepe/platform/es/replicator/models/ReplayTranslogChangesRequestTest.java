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

package com.phonepe.platform.es.replicator.models;

import lombok.extern.slf4j.Slf4j;
import lombok.val;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.ClusterModule;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.xcontent.LoggingDeprecationHandler;
import org.elasticsearch.xcontent.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.util.Collections;

@Slf4j
class ReplayTranslogChangesRequestTest {

    @Test
    void testSerDe() throws IOException {
        SerializedTranslog translog = SerializedTranslog.builder()
                .seqNo(10)
                .translogBytes("test")
                .opType("INDEX")
                .build();

        ReplayTranslogChangesRequest req = new ReplayTranslogChangesRequest("test-index", 1, Collections.singletonList(translog), 1,
                WriteRequest.RefreshPolicy.IMMEDIATE);

        XContentBuilder builder = XContentFactory.jsonBuilder();
        req.toXContent(builder, ToXContent.EMPTY_PARAMS);

        BytesReference data = BytesReference.bytes(builder);

        XContent xContent = XContentFactory.xContent(XContentType.JSON);
        XContentParser parser = createParser(xContent, data);

        ReplayTranslogChangesRequest deser = ReplayTranslogChangesRequest.fromXContent(parser);
        XContentBuilder builder2 = XContentFactory.jsonBuilder();
        deser.toXContent(builder2, ToXContent.EMPTY_PARAMS);
        assertEquals(req, deser);

        assertRequestCanBeSerializedAndDeserialized(new ReplayTranslogChangesRequest("test-index", 1, Collections.singletonList(translog), 1,
                WriteRequest.RefreshPolicy.IMMEDIATE));
        assertRequestCanBeSerializedAndDeserialized(new ReplayTranslogChangesRequest("test-index", 1, Collections.singletonList(translog), 1,
                null));
        assertRequestCanBeSerializedAndDeserialized(new ReplayTranslogChangesRequest("test-index", 1, Collections.singletonList(translog), 1,
                WriteRequest.RefreshPolicy.WAIT_UNTIL));
        assertRequestCanBeSerializedAndDeserialized(new ReplayTranslogChangesRequest("test-index", 1, Collections.singletonList(translog), 1,
                WriteRequest.RefreshPolicy.NONE));
    }

    private static void assertRequestCanBeSerializedAndDeserialized(ReplayTranslogChangesRequest req) throws IOException {
        BytesStreamOutput streamOutput = new BytesStreamOutput();
        req.writeTo(streamOutput);

        val deserReq = new ReplayTranslogChangesRequest();
        deserReq.read(streamOutput.bytes().streamInput());
        assertEquals(req, deserReq);
    }


    protected final XContentParser createParser(XContent xContent, BytesReference data) throws IOException {
        return xContent.createParser(this.xContentRegistry(), LoggingDeprecationHandler.INSTANCE, data.streamInput());
    }

    protected NamedXContentRegistry xContentRegistry() {
        return new NamedXContentRegistry(ClusterModule.getNamedXWriteables());
    }
}