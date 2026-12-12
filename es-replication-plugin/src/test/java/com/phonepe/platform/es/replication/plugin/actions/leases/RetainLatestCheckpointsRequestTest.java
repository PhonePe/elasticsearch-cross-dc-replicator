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

import java.io.IOException;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

public class RetainLatestCheckpointsRequestTest extends AbstractWireSerializingTestCase<RetainLatestCheckpointsRequest> {

    @Override
    protected Writeable.Reader<RetainLatestCheckpointsRequest> instanceReader() {
        return RetainLatestCheckpointsRequest::new;
    }

    @Override
    protected RetainLatestCheckpointsRequest createTestInstance() {
        return new RetainLatestCheckpointsRequest(new String[] {"test-index"},
                IndicesOptions.strictSingleIndexNoExpandForbidClosed(),
                null,
                "test-cluster-id");
    }

    @Override
    protected RetainLatestCheckpointsRequest mutateInstance(RetainLatestCheckpointsRequest retainLatestCheckpointsRequest)
            throws IOException {
        return new RetainLatestCheckpointsRequest(
                new String[] {"test-index-mutated"},
                IndicesOptions.strictSingleIndexNoExpandForbidClosed(),
                null,
                retainLatestCheckpointsRequest.getClusterId() + "_mutated"
        );
    }
}