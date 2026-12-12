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

package com.phonepe.platform.es.connector.source.checkpoint;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.phonepe.platform.es.connector.source.exceptions.CheckpointFlushStrategyMissingException;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpoint;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpointStore;
import com.phonepe.platform.es.replicator.models.EsShardRouting;
import com.phonepe.platform.es.replicator.models.ShardId;
import lombok.extern.slf4j.Slf4j;
import lombok.val;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Singleton
public class ShardsReplicationCheckpointManager {

    private final ShardReplicationCheckpointStore persistenceDelegate;

    private final Map<ShardId, CheckpointFlushStrategy> flushStrategyRegistry;

    private final Map<ShardId, ShardReplicationCheckpoint> registry;

    private final Map<ShardId, ShardReplicationCheckpoint> flushedRegistry;

    private final Map<ShardId, Long> epochRegistry;

    @Inject
    public ShardsReplicationCheckpointManager(final ShardReplicationCheckpointStore shardReplicationCheckpointStore) {
        this.registry = new ConcurrentHashMap<>();
        this.flushedRegistry = new ConcurrentHashMap<>();
        this.flushStrategyRegistry = new ConcurrentHashMap<>();
        this.epochRegistry = new ConcurrentHashMap<>();
        this.persistenceDelegate = shardReplicationCheckpointStore;
    }

    public void registerFlushStrategy(final ShardId shardId, final CheckpointFlushStrategy flushStrategy) {
        flushStrategyRegistry.put(shardId, flushStrategy);
        log.info("Registered flush strategy for shard: {}", shardId);
    }

    public void cleanupShard(final ShardId shardId, long epoch) {
        long currentEpoch = epochRegistry.getOrDefault(shardId, -1L);
        if (currentEpoch != epoch) {
            log.info("Skipping cleanup for shard: {} — current epoch {} does not match task epoch {} (newer task has taken over)",
                    shardId, currentEpoch, epoch);
            return;
        }

        flushStrategyRegistry.remove(shardId);
        registry.remove(shardId);
        flushedRegistry.remove(shardId);
        epochRegistry.remove(shardId);
        log.info("Cleaned up flush strategy, checkpoints and epoch for shard: {}", shardId);
    }

    /**
     * @param shardId identifier for an index shard
     *                <p>
     *                Loads the persisted checkpoint in memory
     */
    public void loadCheckpoint(final ShardId shardId) {
        getPersistedCheckpoint(shardId)
            .ifPresent(checkpoint -> {
                registry.put(shardId, checkpoint);
                flushedRegistry.put(shardId, checkpoint);
            });
    }

    public long incrementEpoch(final ShardId shardId) {
        long newEpoch = persistenceDelegate.incrementEpoch(shardId);
        epochRegistry.put(shardId, newEpoch);
        log.info("Incremented epoch for shard: {} to {}", shardId, newEpoch);
        return newEpoch;
    }

    public long getCurrentEpoch(final ShardId shardId) {
        return epochRegistry.getOrDefault(shardId, -1L);
    }

    /**
     * @param shardId    identifier for an ES index shard
     * @param sequenceNo translog sequence no that needs to be stored
     * @param epoch      epoch from the shard assignment
     * @return true if the checkpoint was flushed to persistent store, false otherwise
     */
    public boolean saveCheckpoint(final ShardId shardId, final long sequenceNo, final long epoch) {
        val checkpoint = ShardReplicationCheckpoint.builder()
            .shardId(shardId)
            .timestamp(System.currentTimeMillis())
            .sequence(sequenceNo)
            .epoch(epoch)
            .build();

        registry.put(shardId, checkpoint);

        return flushCheckpoint(shardId, checkpoint, false);
    }

    public void forceFlushCheckpoint(final ShardId shardId) {
        final Optional<ShardReplicationCheckpoint> checkpoint = getLastCheckpoint(shardId);

        if (checkpoint.isEmpty()) {
            log.error("No checkpoint found in registry for shard: {} - cannot force flush", shardId);
            return;
        }

        if (!flushStrategyRegistry.containsKey(shardId)) {
            log.warn("No flush strategy registered for shard: {} — skipping force flush (newer task may have cleaned up)", shardId);
            return;
        }

        final ShardReplicationCheckpoint epochedCheckpoint = ShardReplicationCheckpoint.builder()
            .shardId(checkpoint.get().getShardId())
            .sequence(checkpoint.get().getSequence())
            .timestamp(checkpoint.get().getTimestamp())
            .epoch(checkpoint.get().getEpoch())
            .build();

        flushCheckpoint(shardId, epochedCheckpoint, true);
    }

    public Optional<ShardReplicationCheckpoint> getLastCheckpoint(final ShardId shardId) {
        return Optional.ofNullable(registry.get(shardId));

    }

    public Optional<ShardReplicationCheckpoint> getPersistedCheckpoint(final ShardId shardId) {
        return persistenceDelegate.getCheckpoint(shardId);
    }

    public Optional<ShardReplicationCheckpoint> getLastFlushedCheckpoint(final ShardId shardId) {
        return Optional.ofNullable(flushedRegistry.get(shardId));

    }

    public void updateFlushCheckpointIfNeeded(final EsShardRouting shardRouting) {

        Optional<ShardReplicationCheckpoint> lastFlushedCheckpoint = getLastFlushedCheckpoint(
            shardRouting.getEsShardId());
        final long checkpointToSave = getStartSequence(shardRouting.getEsShardId()) - 1;

        if (lastFlushedCheckpoint.isEmpty()
            || lastFlushedCheckpoint.get().getSequence()
            < checkpointToSave) {

            long epoch = epochRegistry.getOrDefault(shardRouting.getEsShardId(), 0L);
            saveCheckpoint(shardRouting.getEsShardId(), checkpointToSave, epoch);
        } else if(lastFlushedCheckpoint.get().getSequence() > checkpointToSave) {
            log.warn("Not updating flushed checkpoint for shard: {} as existing flushed checkpoint: {} is greater than checkpoint to save: {}" +
                    "Possible out of order checkpoint update",
                shardRouting.getEsShardId(), lastFlushedCheckpoint.get().getSequence(), checkpointToSave);
        }
    }

    private long getStartSequence(ShardId shardId) {
        return getLastCheckpoint(shardId)
            .map(c -> c.getSequence() + 1)
            .orElse(0L);
    }

    private boolean flushCheckpoint(final ShardId shardId, final ShardReplicationCheckpoint checkpoint, final boolean forceFlush) {

        CheckpointFlushStrategy flushStrategy = flushStrategyRegistry.get(shardId);
        if (flushStrategy == null) {
            throw new CheckpointFlushStrategyMissingException(String.format("No flush strategy registered for shard: %s", shardId));
        }

        val flushed = forceFlush ? flushStrategy.forceFlush(checkpoint) : flushStrategy.flush(checkpoint);
        if (flushed) {
            flushedRegistry.put(shardId, checkpoint);
        }

        return flushed;
    }
}
