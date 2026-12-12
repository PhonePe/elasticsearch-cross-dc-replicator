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

package com.phonepe.platform.es.replicator.contrib;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Inject;
import com.phonepe.platform.es.connector.source.exceptions.EpochFencedException;
import com.phonepe.platform.es.connector.source.store.IndexReplicationCheckpoint;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpoint;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpointStore;
import com.phonepe.platform.es.connector.source.store.ZKCheckpoints;
import com.phonepe.platform.es.replicator.contrib.exceptions.CheckpointFetchException;
import com.phonepe.platform.es.replicator.contrib.exceptions.CheckpointUpdateException;
import com.phonepe.platform.es.replicator.contrib.zookeeper.ZkUtils;
import com.phonepe.platform.es.replicator.models.ShardId;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import java.util.List;
import java.util.Optional;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import jakarta.inject.Named;
import lombok.extern.slf4j.Slf4j;
import org.apache.curator.framework.CuratorFramework;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.data.Stat;

@Slf4j
public class ZkShardReplicationCheckpointStore implements ShardReplicationCheckpointStore {
    private static final int MAX_FENCE_RETRIES = 5;

    private final CuratorFramework curatorFramework;
    private final ObjectMapper mapper;

    private final ReplicatorClusterInfo replicatorClusterInfo;

    @Inject
    public ZkShardReplicationCheckpointStore(@Named("kfkCurator") final CuratorFramework curatorFramework,
                                             final ObjectMapper mapper,
                                             final ReplicatorClusterInfo replicatorClusterInfo) {
        this.curatorFramework = curatorFramework;
        this.mapper = mapper;
        this.replicatorClusterInfo = replicatorClusterInfo;
    }

    @Override
    public boolean saveCheckpoint(final ShardReplicationCheckpoint checkpoint) {
        try {
            writeWithRetry(
                    checkpoint.getShardId(),
                    checkpoint,
                    existing -> {
                        if (existing.getEpoch() > checkpoint.getEpoch()) {
                            String errorMsg = String.format(
                                    "Cannot save checkpoint for shard %s with epoch %d as existing checkpoint has newer epoch %d",
                                    checkpoint.getShardId(), checkpoint.getEpoch(), existing.getEpoch());
                            log.error(errorMsg);
                            throw new EpochFencedException(errorMsg);
                        }
                        return checkpoint;
                    });
            return true;
        } catch (EpochFencedException e) {
            throw e;
        } catch (Exception e) {
            log.error("Error saving checkpoint for shard: {}", checkpoint.getShardId(), e);
            return false;
        }
    }

    private String getPath(final ShardId shardId) {
        return String.format("%s/%s/%d", getBasePath(), shardId.getIndexName(), shardId.getId());
    }

    private String getBasePath() {
        return String.format("/%s/replication/checkpoint", replicatorClusterInfo.getClusterId());
    }

    @Override
    public Optional<ZKCheckpoints> getAllZKCheckpoints() {
        try {
            String path = getBasePath();

            if (curatorFramework.checkExists()
                    .forPath(path) == null) {
                log.info("No checkpoint found for {}", path);
            }

            return Optional.of(curatorFramework.getChildren()
                            .forPath(path)
                            .stream()
                            .map(index -> getIndexReplicationCheckpoint(index, path))
                            .collect(Collectors.toList()))
                    .map(ZKCheckpoints::new);
        } catch (Exception e) {
            log.error("Error ", e);
            throw new CheckpointFetchException("Error fetching checkpoints", e);
        }
    }

    private IndexReplicationCheckpoint getIndexReplicationCheckpoint(String index,
                                                                     String basePath) {
        String childPath = basePath + "/" + index;
        try {
            List<ShardReplicationCheckpoint> shardReplicationCheckpoints = curatorFramework.getChildren()
                    .forPath(childPath)
                    .stream()
                    .map(shard -> {
                        String shardPath = childPath + "/" + shard;
                        return Optional.ofNullable(ZkUtils.readNodeData(curatorFramework, shardPath, mapper,
                                ShardReplicationCheckpoint.class));
                    })
                    .filter(Optional::isPresent)
                    .map(Optional::get)
                    .collect(Collectors.toList());
            return new IndexReplicationCheckpoint(index, shardReplicationCheckpoints);
        } catch (Exception e) {
            log.error("Error while fetching index replication checkpoint for {} in {}", index, childPath, e);
            throw new CheckpointFetchException("Error while fetching index replication checkpoint", e);
        }
    }

    @Override
    public Optional<ShardReplicationCheckpoint> getCheckpoint(final ShardId shardId) {
        try {
            String path = getPath(shardId);

            if (curatorFramework.checkExists().forPath(path) == null) {
                log.info("No checkpoint found for {}", path);
                return Optional.empty();
            }

            return Optional.ofNullable(
                ZkUtils.readNodeData(curatorFramework, path, mapper, ShardReplicationCheckpoint.class));

        } catch (Exception e) {
            log.error("Error ", e);
            throw new CheckpointFetchException(String.format("Error fetching checkpoint for shardId: %s", shardId), e);
        }
    }

    @Override
    public long incrementEpoch(final ShardId shardId) {
        ShardReplicationCheckpoint seed = ShardReplicationCheckpoint.builder()
                .shardId(shardId)
                .sequence(-1L)
                .timestamp(System.currentTimeMillis())
                .epoch(1L)
                .build();

        ShardReplicationCheckpoint result = writeWithRetry(
                shardId,
                seed,
                existing -> {
                    long nextEpoch = existing.getEpoch() + 1;
                    return ShardReplicationCheckpoint.builder()
                            .shardId(existing.getShardId())
                            .sequence(existing.getSequence())
                            .timestamp(existing.getTimestamp())
                            .epoch(nextEpoch)
                            .build();
                });

        log.info("Epoch for shard {} set to {}", shardId, result.getEpoch());
        return result.getEpoch();
    }

    private ShardReplicationCheckpoint writeWithRetry(ShardId shardId,
                                                      ShardReplicationCheckpoint seed,
                                                      UnaryOperator<ShardReplicationCheckpoint> updateFunction) {
        String path = getPath(shardId);

        for (int attempt = 1; attempt <= MAX_FENCE_RETRIES; attempt++) {
            try {
                Stat stat = new Stat();
                Optional<byte[]> nodeData = readNodeData(path, stat);

                if (nodeData.isEmpty()) {
                    Optional<ShardReplicationCheckpoint> created = createNodeIfAbsent(path, shardId, seed, attempt);
                    if (created.isPresent()) {
                        return created.get();
                    }
                    continue;
                }

                ShardReplicationCheckpoint existing = mapper.readValue(nodeData.get(), ShardReplicationCheckpoint.class);
                ShardReplicationCheckpoint updated = updateFunction.apply(existing);

                curatorFramework.setData()
                        .withVersion(stat.getVersion())
                        .forPath(path, mapper.writeValueAsBytes(updated));
                return updated;

            } catch (KeeperException.BadVersionException e) {
                log.warn("Concurrent update for shard {} (attempt {}/{}), retrying...",
                        shardId, attempt, MAX_FENCE_RETRIES);
            } catch (EpochFencedException e) {
                throw e;
            } catch (Exception e) {
                throw new CheckpointUpdateException("Unexpected error updating checkpoint for shard: " + shardId, e);
            }
        }
        throw new CheckpointUpdateException(
                "Failed to update checkpoint for shard " + shardId + " after " + MAX_FENCE_RETRIES + " attempts");
    }

    private Optional<byte[]> readNodeData(String path, Stat stat) throws Exception {
        try {
            return Optional.of(curatorFramework.getData().storingStatIn(stat).forPath(path));
        } catch (KeeperException.NoNodeException e) {
            return Optional.empty();
        }
    }

    private Optional<ShardReplicationCheckpoint> createNodeIfAbsent(String path,
                                                                     ShardId shardId,
                                                                     ShardReplicationCheckpoint seed,
                                                                     int attempt) throws Exception {
        try {
            curatorFramework.create()
                    .creatingParentContainersIfNeeded()
                    .forPath(path, mapper.writeValueAsBytes(seed));
            return Optional.of(seed);
        } catch (KeeperException.NodeExistsException ex) {
            log.debug("Checkpoint node for shard {} created concurrently, retrying (attempt {}/{})",
                    shardId, attempt, MAX_FENCE_RETRIES);
            return Optional.empty();
        }
    }
}
