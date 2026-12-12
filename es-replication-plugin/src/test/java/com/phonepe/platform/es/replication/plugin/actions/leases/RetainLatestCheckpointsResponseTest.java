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

package com.phonepe.platform.es.replication.plugin.actions.leases;

import com.phonepe.platform.es.replicator.models.leases.ShardLeaseApplyResult;
import java.io.IOException;
import lombok.val;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.support.DefaultShardOperationFailedException;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

import java.util.List;

public class RetainLatestCheckpointsResponseTest extends
        AbstractWireSerializingTestCase<RetainLatestCheckpointsResponse> {

    @Override
    protected Writeable.Reader<RetainLatestCheckpointsResponse> instanceReader() {
        return RetainLatestCheckpointsResponse::new;
    }

    @Override
    protected RetainLatestCheckpointsResponse createTestInstance() {
        val indexName = "test-index";
        val exception = new ElasticsearchException(new NullPointerException());
        return new RetainLatestCheckpointsResponse(3, 2, 1,
                List.of(new DefaultShardOperationFailedException(indexName, 2, exception)),
                List.of(new ShardLeaseApplyResult(indexName, 0, 100, true, null),
                        new ShardLeaseApplyResult(indexName, 1, 55, true, null),
                        new ShardLeaseApplyResult(indexName, 2, 12, false, "Unknown")));
    }

    @Override
    protected RetainLatestCheckpointsResponse mutateInstance(RetainLatestCheckpointsResponse response)
            throws IOException {
        return new RetainLatestCheckpointsResponse(response.getTotalShards() + 1, response.getSuccessfulShards() + 1,
                response.getFailedShards(), List.of(),
                List.of());
    }
}