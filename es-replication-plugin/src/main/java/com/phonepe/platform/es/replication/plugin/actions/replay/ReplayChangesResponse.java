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

package com.phonepe.platform.es.replication.plugin.actions.replay;

import com.phonepe.platform.es.replicator.models.ErrorCode;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.action.support.WriteResponse;
import org.elasticsearch.action.support.replication.ReplicationResponse;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;

import java.io.IOException;

@Data
@NoArgsConstructor
public class ReplayChangesResponse extends ReplicationResponse implements WriteResponse {

    private boolean success;
    private long lastSuccessfulSeqNo;
    private long localCheckpoint;
    private long globalCheckpoint;
    private ErrorCode errorCode;


    public ReplayChangesResponse(StreamInput inp) throws IOException {
        super(inp);
        readFrom(inp);
    }

    public void readFrom(final StreamInput in) throws IOException {
        this.success = in.readBoolean();
        this.lastSuccessfulSeqNo = in.readLong();
        String errCode = in.readOptionalString();
        if (errCode != null) {
            this.errorCode = ErrorCode.valueOf(errCode);
        }
        this.localCheckpoint = in.readLong();
        this.globalCheckpoint = in.readLong();
    }

    @Override
    public void writeTo(final StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeBoolean(success);
        out.writeLong(lastSuccessfulSeqNo);
        out.writeOptionalString(errorCode == null ? null : errorCode.name());
        out.writeLong(localCheckpoint);
        out.writeLong(globalCheckpoint);
    }

    @Override
    public void setForcedRefresh(final boolean forcedRefresh) {
        // Intentional no-op: forced refresh tracking is not applicable for replication responses.
        // Index refresh behaviour on the destination cluster is managed independently by the ES node
        // and is not driven by the replication transport layer.
    }
}
