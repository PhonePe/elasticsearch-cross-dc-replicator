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

package com.phonepe.platform.es.connector.source.checkpoint.impl;

import com.phonepe.platform.es.connector.source.checkpoint.CheckpointFlushStrategy;
import com.phonepe.platform.es.connector.source.checkpoint.config.impl.FlushPeriodicallyStrategyConfig;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpoint;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpointStore;
import lombok.extern.slf4j.Slf4j;

import java.time.Instant;

@Slf4j
public class FlushPeriodicallyStrategy implements CheckpointFlushStrategy {
    private final ShardReplicationCheckpointStore shardReplicationCheckpointStore;

    private final FlushPeriodicallyStrategyConfig strategyConfig;

    private long lastFlushTimestampEpochSec;


    public FlushPeriodicallyStrategy(final ShardReplicationCheckpointStore shardReplicationCheckpointStore,
                                     final FlushPeriodicallyStrategyConfig strategyConfig) {
        this.shardReplicationCheckpointStore = shardReplicationCheckpointStore;
        this.strategyConfig = strategyConfig;
        this.lastFlushTimestampEpochSec = 0;
    }

    @Override
    public synchronized boolean flush(final ShardReplicationCheckpoint replicationCheckpoint) {
        if (Instant.now().getEpochSecond() - lastFlushTimestampEpochSec > strategyConfig.getIntervalInSecs()) {
            return forceFlush(replicationCheckpoint);
        }
        return false;
    }

    @Override
    public synchronized boolean forceFlush(final ShardReplicationCheckpoint replicationCheckpoint) {
        log.info("Flushing now {}", replicationCheckpoint);

        boolean saveOperation = shardReplicationCheckpointStore.saveCheckpoint(replicationCheckpoint);

        if(saveOperation)
            lastFlushTimestampEpochSec = Instant.now().getEpochSecond();

        return saveOperation;
    }
}
