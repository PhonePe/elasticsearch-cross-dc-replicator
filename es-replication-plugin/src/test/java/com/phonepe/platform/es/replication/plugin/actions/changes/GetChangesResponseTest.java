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
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;

public class GetChangesResponseTest extends AbstractWireSerializingTestCase<GetChangesResponse> {

    @Override
    protected Writeable.Reader<GetChangesResponse> instanceReader() {
        return GetChangesResponse::new;
    }

    @Override
    protected GetChangesResponse createTestInstance() {
        return new GetChangesResponse(
                Collections.singletonList(new Translog.Index("type", "id", 0, randomNonNegativeLong(),
                        randomNonNegativeLong(), "{}".getBytes(StandardCharsets.UTF_8), null, - 1)),
                        0,
                        10,
                        5,
                        List.of("a")
                );
    }
}