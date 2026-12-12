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

import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import org.elasticsearch.action.support.replication.ReplicatedWriteRequest;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.translog.Translog;

import java.io.IOException;
import java.util.List;

@Getter
@EqualsAndHashCode
@SuppressWarnings("java:S110") // This class has 6 parents which is greater than 5 authorized.
public class ReplayChangesRequest extends ReplicatedWriteRequest<ReplayChangesRequest> {
    private final String leaderIndex;
    private final List<Translog.Operation> changes;
    private final long maxSeqNoOfUpdatesOrDeletes;

    public ReplayChangesRequest(final StreamInput in) throws IOException {
        super(in);
        this.leaderIndex = in.readString();
        this.changes = in.readCollectionAsList(Translog.Operation::readOperation);
        this.maxSeqNoOfUpdatesOrDeletes = in.readLong();
    }

    @Builder
    public ReplayChangesRequest(final ShardId shardId,
                                String leaderIndex,
                                List<Translog.Operation> changes,
                                long maxSeqNoOfUpdatesOrDeletes) {
        super(shardId);
        this.leaderIndex = leaderIndex;
        this.changes = changes;
        this.maxSeqNoOfUpdatesOrDeletes = maxSeqNoOfUpdatesOrDeletes;
    }

    @Override
    public void writeTo(final StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeString(leaderIndex);
        out.writeCollection(changes, (outStream, change) -> change.writeTo(outStream));
        out.writeLong(maxSeqNoOfUpdatesOrDeletes);
    }


    @Override
    public String toString() {
        return String.format("ReplayChangesRequest[changes=%s]", changes.size()) ;
    }
}
