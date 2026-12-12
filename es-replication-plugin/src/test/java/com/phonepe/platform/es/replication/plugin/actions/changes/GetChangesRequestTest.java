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