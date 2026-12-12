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

package com.phonepe.platform.es.replicator.contrib.controlplane;

import com.phonepe.platform.es.replicator.models.ShardId;
import lombok.extern.slf4j.Slf4j;
import org.apache.helix.NotificationContext;
import org.apache.helix.model.Message;
import org.apache.helix.participant.statemachine.StateModel;
import org.apache.helix.participant.statemachine.StateModelInfo;
import org.apache.helix.participant.statemachine.Transition;

@Slf4j
@StateModelInfo(initialState = "OFFLINE", states = {"ONLINE", "OFFLINE"})
public class ShardReplicationStateModel extends StateModel {

    static final String PARTITION_SEPARATOR = "_";

    private final String workerId;


    ShardReplicationStateModel(final String workerId) {
        this.workerId = workerId;
    }

    @Transition(from = "OFFLINE", to = "ONLINE")
    public void onBecomeOnlineFromOffline(final Message message, final NotificationContext context) {
        log.info("Shard '{}' transitioning OFFLINE -> ONLINE on worker '{}'", message.getPartitionName(), workerId);
    }

    @Transition(from = "ONLINE", to = "OFFLINE")
    public void onBecomeOfflineFromOnline(final Message message, final NotificationContext context) {
        log.info("Shard '{}' transitioning ONLINE -> OFFLINE on worker '{}'", message.getPartitionName(), workerId);
    }

    @Transition(from = "OFFLINE", to = "DROPPED")
    public void onBecomeDroppedFromOffline(final Message message, final NotificationContext context) {
        log.info("Shard '{}' transitioning OFFLINE -> DROPPED on worker '{}'", message.getPartitionName(), workerId);
    }

    public static ShardId toShardId(final String partitionName) {
        int sep = partitionName.lastIndexOf(PARTITION_SEPARATOR);
        if (sep < 0) {
            throw new IllegalArgumentException(
                    "Unexpected partition name format (expected 'indexName_shardId'): " + partitionName);
        }
        String indexName = partitionName.substring(0, sep);
        int shardIdInt = Integer.parseInt(partitionName.substring(sep + PARTITION_SEPARATOR.length()));
        return ShardId.of(indexName, shardIdInt);
    }
}

