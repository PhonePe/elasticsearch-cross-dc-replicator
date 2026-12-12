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
import org.elasticsearch.common.Strings;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.junit.jupiter.api.Test;

import java.io.IOException;


@Slf4j
class ApplyTranslogResponseTest {

    @Test
    void fromXContent() throws IOException {
        ReplayTranslogChangesResponse response = ReplayTranslogChangesResponse.builder()
                .errorCode(ErrorCode.MAPPING_UPDATE_REQUIRED)
                .success(false)
                .errorMessage("Need mappig update")
                .sequence(100)
                .build();

        XContentBuilder builder = XContentFactory.jsonBuilder();
        response.toXContent(builder, null);
        String content = Strings.toString(builder);
        log.info("Content: {}", content);
    }
}