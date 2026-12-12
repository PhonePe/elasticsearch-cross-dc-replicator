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

package com.phonepe.platform.es.connector.sink.config;

import lombok.Builder;
import lombok.NonNull;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;
import org.elasticsearch.action.support.WriteRequest;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;

@Value
@Builder
@Jacksonized
public class TranslogChangesStreamProcessorConfig {
    @Valid
    @NotNull
    @NonNull
    TranslogChangeRetryConfig retryConfig;

    @Builder.Default
    TranslogChangesReplayConfig replayConfig = new TranslogChangesReplayConfig(WriteRequest.RefreshPolicy.NONE);

    @Value
    @Jacksonized
    @Builder
    public static class TranslogChangeRetryConfig {
        int delayInSecs;

        int maxRetries;
    }


    @Value
    @Builder
    @Jacksonized
    public static class TranslogChangesReplayConfig {
        @Builder.Default
        WriteRequest.RefreshPolicy refreshPolicy = WriteRequest.RefreshPolicy.NONE;
    }
}
