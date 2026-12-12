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

import static org.elasticsearch.action.support.replication.ReplicationResponse.NO_FAILURES;

import com.phonepe.platform.es.replicator.models.ErrorCode;
import java.io.IOException;
import org.elasticsearch.action.support.replication.ReplicationResponse.ShardInfo;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

public class ReplayChangesResponseTest extends AbstractWireSerializingTestCase<ReplayChangesResponse> {

    @Override
    protected Writeable.Reader<ReplayChangesResponse> instanceReader() {
        return ReplayChangesResponse::new;
    }

    @Override
    protected ReplayChangesResponse createTestInstance() {
        ReplayChangesResponse response = new ReplayChangesResponse();
        response.setLastSuccessfulSeqNo(0);
        response.setSuccess(false);
        response.setErrorCode(ErrorCode.MAPPING_UPDATE_REQUIRED);
        response.setShardInfo(ShardInfo.of(1, 1, NO_FAILURES));
        return response;
    }

    @Override
     protected ReplayChangesResponse mutateInstance(ReplayChangesResponse replayChangesResponse) throws IOException {
         ReplayChangesResponse mutated = new ReplayChangesResponse();
         mutated.setLastSuccessfulSeqNo(replayChangesResponse.getLastSuccessfulSeqNo() + 1);
         mutated.setSuccess(!replayChangesResponse.isSuccess());
         mutated.setErrorCode(ErrorCode.MAPPING_UPDATE_REQUIRED); // Different error code
         mutated.setShardInfo(ShardInfo.of(1, 1, NO_FAILURES)); // Different shard info
         mutated.setLocalCheckpoint(replayChangesResponse.getLocalCheckpoint() + 1);
         mutated.setGlobalCheckpoint(replayChangesResponse.getGlobalCheckpoint() + 1);
         return mutated;
     }
}