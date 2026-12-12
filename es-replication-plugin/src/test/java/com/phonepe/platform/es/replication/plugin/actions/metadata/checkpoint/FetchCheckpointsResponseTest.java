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

package com.phonepe.platform.es.replication.plugin.actions.metadata.checkpoint;

import com.phonepe.platform.es.replicator.models.checkpoint.IndexCheckpoints;
import com.phonepe.platform.es.replicator.models.checkpoint.ShardCheckpoint;
import java.io.IOException;
import lombok.val;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.support.DefaultShardOperationFailedException;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

import java.util.List;

public class FetchCheckpointsResponseTest extends AbstractWireSerializingTestCase<FetchCheckpointsResponse> {

    public static final String INDEX_NAME = "test-index";

    @Override
    protected Writeable.Reader<FetchCheckpointsResponse> instanceReader() {
        return FetchCheckpointsResponse::new;
    }

    @Override
    protected FetchCheckpointsResponse createTestInstance() {
        val exception = new ElasticsearchException(new NullPointerException());
        return new FetchCheckpointsResponse(3, 2, 1,
                List.of(new DefaultShardOperationFailedException(INDEX_NAME, 2, exception)),
                List.of(new IndexCheckpoints(INDEX_NAME,
                        List.of(new ShardCheckpoint(INDEX_NAME, "UUID", 0, 100, 100, 100, 100, 99),
                                new ShardCheckpoint(INDEX_NAME, "UUID", 1, 101, 101, 101, 101, 98)))));
    }

    @Override
    protected FetchCheckpointsResponse mutateInstance(FetchCheckpointsResponse response) throws IOException {
        return new FetchCheckpointsResponse(response.getTotalShards() + 1, response.getSuccessfulShards() + 1,
                response.getFailedShards(), List.of(), List.of(new IndexCheckpoints(INDEX_NAME,
                List.of(new ShardCheckpoint(INDEX_NAME, "UUID", 0, 200, 200, 200, 200, 199),
                        new ShardCheckpoint(INDEX_NAME, "UUID", 1, 201, 201, 201, 201, 198)))));
    }
}