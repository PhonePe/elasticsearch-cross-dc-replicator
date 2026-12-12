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

import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.broadcast.BroadcastRequest;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;

import java.io.IOException;

@Data
@NoArgsConstructor
public class FetchCheckpointsRequest extends BroadcastRequest<FetchCheckpointsRequest> {

    public FetchCheckpointsRequest(StreamInput in) throws IOException {
        super(in);
    }

    @Builder
    public FetchCheckpointsRequest(String[] indices, IndicesOptions indicesOptions, @Nullable TimeValue timeout) {
        super(indices, indicesOptions, timeout);
    }

    @Override
    public ActionRequestValidationException validate() {
        return null;
    }
}
