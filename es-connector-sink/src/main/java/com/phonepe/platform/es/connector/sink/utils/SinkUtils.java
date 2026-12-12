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

package com.phonepe.platform.es.connector.sink.utils;

import com.phonepe.platform.es.replicator.models.checkpoint.AllIndicesCheckpoints;
import com.phonepe.platform.es.replicator.models.checkpoint.IndexReplicationCheckpointsResetRequest;
import com.phonepe.platform.es.replicator.models.checkpoint.IndexReplicationCheckpointsResetRequest.ShardCheckpoint;
import java.util.List;
import java.util.stream.Collectors;
import lombok.experimental.UtilityClass;

@UtilityClass
public class SinkUtils {

    public static final String LARGE_TRANSLOG_DOCUMENT_ID = "largeTranslogDocumentId";
    public static final String REPLICATION_SINK_LARGE_TRANSLOG_ENDPOINT = "/v1/replication/sink/large-translog";

    public List<IndexReplicationCheckpointsResetRequest> transformToShardCheckpointDto(final AllIndicesCheckpoints allIndicesCheckpoints) {

        return allIndicesCheckpoints.getCheckpointsMetadata().stream()
            .map(index ->
                new IndexReplicationCheckpointsResetRequest(index.getIndexName(),
                    index.getShardsCheckpointMetadata().stream()
                        .map(shardCheckpoint -> new ShardCheckpoint(shardCheckpoint.getShardId(),
                            shardCheckpoint.getLastSyncedGlobalCheckpoint()))
                        .collect(Collectors.toList())
                ))
            .collect(Collectors.toList());
    }

    public boolean matchesAutoFollowIndexPattern(String regex, String indexName) {
        return indexName.matches(regex);
    }
}
