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
import com.phonepe.platform.es.connector.source.exceptions.EpochFencedException;
import com.phonepe.platform.es.connector.source.store.IndexReplicationCheckpoint;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpoint;
import com.phonepe.platform.es.connector.source.store.ZKCheckpoints;
import com.phonepe.platform.es.replicator.contrib.exceptions.CheckpointFetchException;
import com.phonepe.platform.es.replicator.contrib.exceptions.CheckpointUpdateException;
import com.phonepe.platform.es.replicator.contrib.zookeeper.ZkUtils;
import com.phonepe.platform.es.replicator.models.ShardId;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import org.apache.curator.framework.CuratorFramework;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.data.Stat;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Answers;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ZkShardReplicationCheckpointStoreTest {

    @Mock(answer = Answers.RETURNS_DEEP_STUBS)
    private CuratorFramework curatorFramework;

    @Mock
    private ReplicatorClusterInfo replicatorClusterInfo;

    private ObjectMapper mapper;
    private ZkShardReplicationCheckpointStore store;

    private final ShardId testShardId = ShardId.of("test-index", 0);
    private final String basePath = "/test-cluster/replication/checkpoint";
    private final String shardPath = basePath + "/test-index/0";

    @BeforeEach
    void setUp() {
        mapper = new ObjectMapper();
        when(replicatorClusterInfo.getClusterId()).thenReturn("test-cluster");
        store = new ZkShardReplicationCheckpointStore(curatorFramework, mapper, replicatorClusterInfo);
    }


    @Test
    void testSaveCheckpoint_Success() throws Exception {
        ShardReplicationCheckpoint existing = createCheckpoint(1L);
        ShardReplicationCheckpoint incoming = createCheckpoint(2L);

        when(curatorFramework.getData().storingStatIn(any(Stat.class)).forPath(shardPath))
                .thenReturn(mapper.writeValueAsBytes(existing));
        when(curatorFramework.setData().withVersion(anyInt()).forPath(eq(shardPath), any(byte[].class)))
                .thenReturn(new Stat());

        assertTrue(store.saveCheckpoint(incoming), "Checkpoint should be saved successfully");
    }

    @Test
    void testSaveCheckpoint_EpochFencedException() throws Exception {
        ShardReplicationCheckpoint existing = createCheckpoint(5L);
        ShardReplicationCheckpoint incoming = createCheckpoint(2L);

        when(curatorFramework.getData().storingStatIn(any(Stat.class)).forPath(shardPath))
                .thenReturn(mapper.writeValueAsBytes(existing));

        assertThrows(EpochFencedException.class, () -> store.saveCheckpoint(incoming));
    }

    @Test
    void testSaveCheckpoint_NodeAbsent_CreatesNewNode() throws Exception {
        ShardReplicationCheckpoint incoming = createCheckpoint(1L);

        when(curatorFramework.getData().storingStatIn(any(Stat.class)).forPath(shardPath))
                .thenThrow(new KeeperException.NoNodeException());
        when(curatorFramework.create().creatingParentContainersIfNeeded().forPath(eq(shardPath), any(byte[].class)))
                .thenReturn(shardPath);

        assertTrue(store.saveCheckpoint(incoming), "Checkpoint should be successfully created");
    }

    @Test
    void testSaveCheckpoint_GenericException_ReturnsFalse() throws Exception {
        ShardReplicationCheckpoint incoming = createCheckpoint(1L);

        when(curatorFramework.getData().storingStatIn(any(Stat.class)).forPath(shardPath))
                .thenThrow(new RuntimeException("ZK Connection Lost"));

        assertFalse(store.saveCheckpoint(incoming), "Should return false on generic exception");
    }

    @Test
    void testIncrementEpoch_Success() throws Exception {
        ShardReplicationCheckpoint existing = createCheckpoint(1L);

        when(curatorFramework.getData().storingStatIn(any(Stat.class)).forPath(shardPath))
                .thenReturn(mapper.writeValueAsBytes(existing));
        when(curatorFramework.setData().withVersion(anyInt()).forPath(eq(shardPath), any(byte[].class)))
                .thenReturn(new Stat());

        long nextEpoch = store.incrementEpoch(testShardId);

        assertEquals(2L, nextEpoch, "Epoch should be incremented to 2");
    }

    @Test
    void testIncrementEpoch_RetriesOnBadVersionAndSucceeds() throws Exception {
        ShardReplicationCheckpoint existing = createCheckpoint(1L);

        when(curatorFramework.getData().storingStatIn(any(Stat.class)).forPath(shardPath))
                .thenReturn(mapper.writeValueAsBytes(existing));

        when(curatorFramework.setData().withVersion(anyInt()).forPath(eq(shardPath), any(byte[].class)))
                .thenThrow(new KeeperException.BadVersionException())
                .thenReturn(new Stat());

        long nextEpoch = store.incrementEpoch(testShardId);

        assertEquals(2L, nextEpoch, "Epoch should be incremented to 2 after retry");
        verify(curatorFramework.setData().withVersion(anyInt()), times(2)).forPath(eq(shardPath), any(byte[].class));
    }

    @Test
    void testIncrementEpoch_ExceedsMaxRetries_ThrowsCheckpointUpdateException() throws Exception {
        ShardReplicationCheckpoint existing = createCheckpoint(1L);

        when(curatorFramework.getData().storingStatIn(any(Stat.class)).forPath(shardPath))
                .thenReturn(mapper.writeValueAsBytes(existing));

        when(curatorFramework.setData().withVersion(anyInt()).forPath(eq(shardPath), any(byte[].class)))
                .thenThrow(new KeeperException.BadVersionException());

        assertThrows(CheckpointUpdateException.class, () -> store.incrementEpoch(testShardId));
        
        verify(curatorFramework.setData().withVersion(anyInt()), times(5)).forPath(eq(shardPath), any(byte[].class));
    }

    @Test
    void testGetCheckpoint_Exists_ReturnsCheckpoint() throws Exception {
        ShardReplicationCheckpoint expectedCheckpoint = createCheckpoint(1L);

        when(curatorFramework.checkExists().forPath(shardPath)).thenReturn(new Stat());

        try (MockedStatic<ZkUtils> mockedZkUtils = mockStatic(ZkUtils.class)) {
            mockedZkUtils.when(() -> ZkUtils.readNodeData(eq(curatorFramework), eq(shardPath), eq(mapper), eq(ShardReplicationCheckpoint.class)))
                    .thenReturn(expectedCheckpoint);

            Optional<ShardReplicationCheckpoint> result = store.getCheckpoint(testShardId);

            assertTrue(result.isPresent());
            assertEquals(1L, result.get().getEpoch());
        }
    }

    @Test
    void testGetCheckpoint_NotExists_ReturnsEmpty() throws Exception {
        when(curatorFramework.checkExists().forPath(shardPath)).thenReturn(null);

        Optional<ShardReplicationCheckpoint> result = store.getCheckpoint(testShardId);

        assertFalse(result.isPresent());
    }

    @Test
    void testGetCheckpoint_ThrowsException_WrapsInCheckpointFetchException() throws Exception {
        when(curatorFramework.checkExists().forPath(shardPath))
                .thenThrow(new RuntimeException("Connection error"));

        assertThrows(CheckpointFetchException.class, () -> store.getCheckpoint(testShardId));
    }

    @Test
    void testGetAllZKCheckpoints_Success() throws Exception {
        ShardReplicationCheckpoint expectedCp = createCheckpoint(1L);

        when(curatorFramework.checkExists().forPath(basePath)).thenReturn(new Stat());
        
        when(curatorFramework.getChildren().forPath(basePath)).thenReturn(Collections.singletonList("test-index"));
        when(curatorFramework.getChildren().forPath(basePath + "/test-index")).thenReturn(Collections.singletonList("0"));

        try (MockedStatic<ZkUtils> mockedZkUtils = mockStatic(ZkUtils.class)) {
            mockedZkUtils.when(() -> ZkUtils.readNodeData(eq(curatorFramework), eq(shardPath), eq(mapper), eq(ShardReplicationCheckpoint.class)))
                    .thenReturn(expectedCp);

            Optional<ZKCheckpoints> result = store.getAllZKCheckpoints();

            assertTrue(result.isPresent());
            List<IndexReplicationCheckpoint> indices = result.get().getIndexReplicationCheckpoints();
            assertEquals(1, indices.size());
            assertEquals("test-index", indices.get(0).getIndexName());
            assertEquals(1, indices.get(0).getShardReplicationCheckpoints().size());
            assertEquals(1L, indices.get(0).getShardReplicationCheckpoints().get(0).getEpoch());
        }
    }

    @Test
    void testGetAllZKCheckpoints_FetchException() throws Exception {
        when(curatorFramework.checkExists().forPath(basePath)).thenThrow(new RuntimeException("ZK error"));

        assertThrows(CheckpointFetchException.class, () -> store.getAllZKCheckpoints());
    }

    private ShardReplicationCheckpoint createCheckpoint(long epoch) {
        return ShardReplicationCheckpoint.builder()
                .shardId(testShardId)
                .sequence(100L)
                .timestamp(System.currentTimeMillis())
                .epoch(epoch)
                .build();
    }
}