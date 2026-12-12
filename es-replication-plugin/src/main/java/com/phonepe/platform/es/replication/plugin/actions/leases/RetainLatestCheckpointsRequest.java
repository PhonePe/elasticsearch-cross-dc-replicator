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

import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.val;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.broadcast.BroadcastRequest;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;

import java.io.IOException;

@Data
@NoArgsConstructor
public class RetainLatestCheckpointsRequest extends BroadcastRequest<RetainLatestCheckpointsRequest> {
    private String clusterId;

    @Builder
    public RetainLatestCheckpointsRequest(String[] indices,
                                          IndicesOptions indicesOptions,
                                          @Nullable TimeValue timeout,
                                          String clusterId) {
        super(indices, indicesOptions, timeout);
        this.clusterId = clusterId;
    }

    public RetainLatestCheckpointsRequest(StreamInput in) throws IOException {
        super(in);
        this.clusterId = in.readString();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeString(clusterId);
    }

    @Override
    public ActionRequestValidationException validate() {
        if (clusterId == null) {
            val excp = new ActionRequestValidationException();
            excp.addValidationError("ClusterId is mandatory and can not be null");
            return excp;
        }
        return null;
    }
}
