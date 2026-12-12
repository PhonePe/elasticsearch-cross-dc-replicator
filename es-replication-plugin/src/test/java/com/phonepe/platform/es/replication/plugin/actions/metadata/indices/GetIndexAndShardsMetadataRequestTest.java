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

package com.phonepe.platform.es.replication.plugin.actions.metadata.indices;

import java.io.IOException;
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

    @Override
    protected GetIndexAndShardsMetadataRequest mutateInstance(GetIndexAndShardsMetadataRequest request)
        throws IOException {
            return new GetIndexAndShardsMetadataRequest("test-index-mutated", "UUID2");
    }
}