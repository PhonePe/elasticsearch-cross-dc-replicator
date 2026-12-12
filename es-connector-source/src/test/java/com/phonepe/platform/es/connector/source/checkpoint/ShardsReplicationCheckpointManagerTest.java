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

import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import com.phonepe.platform.es.connector.source.exceptions.CheckpointFlushStrategyMissingException;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpoint;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpointStore;
import com.phonepe.platform.es.replicator.models.EsShardRouting;
import com.phonepe.platform.es.replicator.models.ShardId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Optional;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.reset;

@ExtendWith(MockitoExtension.class)
public class ShardsReplicationCheckpointManagerTest {

    @Mock
    private ShardReplicationCheckpointStore store;
    @Mock
    private CheckpointFlushStrategy flushStrategy;

    @Mock
    private SourceEventsPublisher sourceEventsPublisher;

    @InjectMocks
    private ShardsReplicationCheckpointManager manager;

    private ShardId shardId;
    private EsShardRouting routing;

    @BeforeEach
    void setUp() {
        shardId = ShardId.of("test-index", 1);
        routing = EsShardRouting.builder().indexName("test-index").shardId(1).build();

        // Register flush strategy for the default shard
        manager.registerFlushStrategy(shardId, flushStrategy);
    }

    @Test
    void saveCheckpoint_withoutRegisteredStrategy_shouldThrowException() {
        // Arrange
        final ShardId unregisteredShardId = ShardId.of("unregistered-index", 3);

        // Act & Assert
        assertThrows(CheckpointFlushStrategyMissingException.class, () -> manager.saveCheckpoint(unregisteredShardId, 50L, 1L));

        // Verify checkpoint is still saved in registry but not in flushed registry
        assertEquals(50L, manager.getLastCheckpoint(unregisteredShardId).orElseThrow().getSequence());
        assertTrue(manager.getLastFlushedCheckpoint(unregisteredShardId).isEmpty());
    }

    @Test
    void loadCheckpoint_shouldLoadAndPopulateRegistries() {
        final ShardReplicationCheckpoint persisted = ShardReplicationCheckpoint.builder()
                .shardId(shardId)
                .sequence(100L)
                .timestamp(1234L)
                .build();
        when(store.getCheckpoint(shardId)).thenReturn(Optional.of(persisted));

        manager.loadCheckpoint(shardId);

        assertEquals(Optional.of(persisted), manager.getLastCheckpoint(shardId));
        assertEquals(Optional.of(persisted), manager.getLastFlushedCheckpoint(shardId));
    }

    @Test
    void loadCheckpoint_absentDoesNothing() {
        when(store.getCheckpoint(shardId)).thenReturn(Optional.empty());

        manager.loadCheckpoint(shardId);

        assertTrue(manager.getLastCheckpoint(shardId).isEmpty());
        assertTrue(manager.getLastFlushedCheckpoint(shardId).isEmpty());
    }

    @Test
    void saveCheckpoint_flushSuccess_updatesFlushedRegistryAndReturnsTrue() {
        when(flushStrategy.flush(any())).thenReturn(true);

        final boolean flushed = manager.saveCheckpoint(shardId, 55L, 1L);
        assertTrue(flushed);

        final ShardReplicationCheckpoint last = manager.getLastCheckpoint(shardId).orElseThrow();
        final ShardReplicationCheckpoint lastFlushed = manager.getLastFlushedCheckpoint(shardId).orElseThrow();
        assertEquals(55L, last.getSequence());
        assertEquals(last, lastFlushed);

        final ArgumentCaptor<ShardReplicationCheckpoint> cpCaptor = ArgumentCaptor.forClass(ShardReplicationCheckpoint.class);
        verify(flushStrategy, times(1)).flush(cpCaptor.capture());
        assertEquals(55L, cpCaptor.getValue().getSequence());
    }

    @Test
    void saveCheckpoint_flushFailure_doesNotUpdateFlushedRegistryReturnsFalse() {
        when(flushStrategy.flush(any())).thenReturn(false);

        final boolean flushed = manager.saveCheckpoint(shardId, 77L, 1L);

        assertFalse(flushed);
        assertEquals(77L, manager.getLastCheckpoint(shardId).orElseThrow().getSequence());
        assertTrue(manager.getLastFlushedCheckpoint(shardId).isEmpty());
    }

    @Test
    void getPersistedCheckpoint_delegatesToStore() {
        final ShardReplicationCheckpoint persisted = ShardReplicationCheckpoint.builder()
                .shardId(shardId)
                .sequence(11L)
                .timestamp(999L)
                .build();
        when(store.getCheckpoint(shardId)).thenReturn(Optional.of(persisted));

        assertEquals(Optional.of(persisted), manager.getPersistedCheckpoint(shardId));
        verify(store).getCheckpoint(shardId);
    }

    @Test
    void updateFlushCheckpointIfNeeded_flushedMissing_lastCheckpointPresent_triggersSave() {
        when(flushStrategy.flush(any())).thenReturn(true);

        manager.updateFlushCheckpointIfNeeded(routing);

        ArgumentCaptor<ShardReplicationCheckpoint> cpCaptor = ArgumentCaptor.forClass(ShardReplicationCheckpoint.class);
        verify(flushStrategy).flush(cpCaptor.capture());
        assertEquals(-1, cpCaptor.getValue().getSequence());
    }

    @Test
    void updateFlushCheckpointIfNeeded_flushedBehind_triggersSave() {
        when(flushStrategy.flush(any())).thenReturn(true);
        manager.saveCheckpoint(shardId, 10L, 1L);

        when(flushStrategy.flush(any())).thenReturn(false);
        manager.saveCheckpoint(shardId, 15L, 1L);

        assertEquals(15L, manager.getLastCheckpoint(shardId).orElseThrow().getSequence());
        assertEquals(10L, manager.getLastFlushedCheckpoint(shardId).orElseThrow().getSequence());

        //Reset interactions with flush registry
        reset(flushStrategy);
        when(flushStrategy.flush(any())).thenReturn(true);
        manager.updateFlushCheckpointIfNeeded(routing);

        ArgumentCaptor<ShardReplicationCheckpoint> cpCaptor = ArgumentCaptor.forClass(ShardReplicationCheckpoint.class);
        verify(flushStrategy).flush(cpCaptor.capture());
        assertEquals(15L, cpCaptor.getValue().getSequence());
    }

    /**
     * Provides test cases for sequence number scenarios in updateFlushCheckpointIfNeeded
     * Arguments: lastCheckpointSeqNo, flushedSeqNo, expectedSaveTriggered, testDescription
     */
    private static Stream<Arguments> updateFlushCheckpointTestCases() {
        return Stream.of(
            // lastCheckpointSeqNo, flushedSeqNo, expectedSaveTriggered, testDescription
            Arguments.of(100L, 50L, true, "Should save when flushed is behind last checkpoint"),
            Arguments.of(100L, 99L, true, "Should save when flushed is one behind last checkpoint"),
            Arguments.of(100L, 100L, false, "Should not save when flushed equals last checkpoint"),
            Arguments.of(100L, 101L, false, "Should not save when flushed is ahead of last checkpoint"),
            Arguments.of(1L, 0L, true, "Should save when moving from zero to first sequence"),
            Arguments.of(Long.MAX_VALUE, Long.MAX_VALUE - 1, true, "Should save at max boundary")
        );
    }

    @ParameterizedTest(name = "{3}")
    @MethodSource("updateFlushCheckpointTestCases")
    void updateFlushCheckpointIfNeeded_variousSequenceNumbers(long lastCheckpointSeqNo, long flushedSeqNo,
                                                               boolean expectedSaveTriggered, String testDescription) {
        // Arrange
        // Set up flushed checkpoint first if needed
        if (flushedSeqNo >= 0) {
            when(flushStrategy.flush(any())).thenReturn(true);
            manager.saveCheckpoint(shardId, flushedSeqNo, 1L);
        }

        when(flushStrategy.flush(any())).thenReturn(false);
        manager.saveCheckpoint(shardId, lastCheckpointSeqNo, 1L);

        // Reset to prepare for the actual test
        reset(flushStrategy);
        if (expectedSaveTriggered) {
            when(flushStrategy.flush(any())).thenReturn(true);
        }

        // Act
        manager.updateFlushCheckpointIfNeeded(routing);

        // Assert
        verify(flushStrategy, times(expectedSaveTriggered ? 1 : 0)).flush(any());

        if (expectedSaveTriggered) {
            // Verify the checkpoint to save is lastCheckpointSeqNo (since getStartSequence returns lastCheckpoint.seq + 1, and we save seq - 1)
            final ArgumentCaptor<ShardReplicationCheckpoint> captor = ArgumentCaptor.forClass(ShardReplicationCheckpoint.class);
            verify(flushStrategy).flush(captor.capture());
            assertEquals(lastCheckpointSeqNo, captor.getValue().getSequence(), testDescription);
        }
    }

    @Test
    void saveCheckpoint_shouldCreateCheckpointWithCurrentTimestamp() throws InterruptedException {
        when(flushStrategy.flush(any())).thenReturn(true);

        final long beforeSave = System.currentTimeMillis();
        Thread.sleep(2); // Small delay to ensure timestamp difference
        manager.saveCheckpoint(shardId, 100L, 1L);
        final long afterSave = System.currentTimeMillis();

        final ShardReplicationCheckpoint saved = manager.getLastCheckpoint(shardId).orElseThrow();
        assertTrue(saved.getTimestamp() >= beforeSave);
        assertTrue(saved.getTimestamp() <= afterSave);
    }

    @Test
    void registerFlushStrategy_multipleShards_shouldMaintainIndependentStrategies() {
        // Arrange
        final ShardId shard1 = ShardId.of("index1", 0);
        final ShardId shard2 = ShardId.of("index2", 1);
        final CheckpointFlushStrategy strategy1 = org.mockito.Mockito.mock(CheckpointFlushStrategy.class);
        final CheckpointFlushStrategy strategy2 = org.mockito.Mockito.mock(CheckpointFlushStrategy.class);

        when(strategy1.flush(any())).thenReturn(true);
        when(strategy2.flush(any())).thenReturn(false);

        // Act
        manager.registerFlushStrategy(shard1, strategy1);
        manager.registerFlushStrategy(shard2, strategy2);

        final boolean result1 = manager.saveCheckpoint(shard1, 100L, 1L);
        final boolean result2 = manager.saveCheckpoint(shard2, 200L, 1L);

        // Assert
        assertTrue(result1, "Shard1 should flush successfully");
        assertFalse(result2, "Shard2 should fail to flush");

        verify(strategy1).flush(any());
        verify(strategy2).flush(any());

        // Verify shard1 has flushed checkpoint but shard2 doesn't
        assertEquals(100L, manager.getLastFlushedCheckpoint(shard1).orElseThrow().getSequence());
        assertTrue(manager.getLastFlushedCheckpoint(shard2).isEmpty());
    }

    @Test
    void twoShardsWithDifferentFlushStrategies_shouldProduceDifferentResults() {
        // Arrange
        final ShardId successShard = ShardId.of("success-index", 0);
        final ShardId failureShard = ShardId.of("failure-index", 1);

        final CheckpointFlushStrategy successStrategy = org.mockito.Mockito.mock(CheckpointFlushStrategy.class);
        final CheckpointFlushStrategy failureStrategy = org.mockito.Mockito.mock(CheckpointFlushStrategy.class);

        when(successStrategy.flush(any())).thenReturn(true);
        when(failureStrategy.flush(any())).thenReturn(false);

        // Act
        manager.registerFlushStrategy(successShard, successStrategy);
        manager.registerFlushStrategy(failureShard, failureStrategy);

        final boolean successResult = manager.saveCheckpoint(successShard, 150L, 1L);
        final boolean failureResult = manager.saveCheckpoint(failureShard, 250L, 1L);

        // Assert
        // Success shard should flush successfully
        assertTrue(successResult, "Success shard should return true");
        verify(successStrategy).flush(any());
        assertEquals(150L, manager.getLastCheckpoint(successShard).orElseThrow().getSequence());
        assertEquals(150L, manager.getLastFlushedCheckpoint(successShard).orElseThrow().getSequence());

        // Failure shard should fail to flush
        assertFalse(failureResult, "Failure shard should return false");
        verify(failureStrategy).flush(any());
        assertEquals(250L, manager.getLastCheckpoint(failureShard).orElseThrow().getSequence());
        assertTrue(manager.getLastFlushedCheckpoint(failureShard).isEmpty(),
                   "Failure shard should not have flushed checkpoint");

        // Verify both strategies were called independently
        verify(successStrategy, times(1)).flush(any());
        verify(failureStrategy, times(1)).flush(any());
    }

    @ParameterizedTest(name = "Shard {0}: {3}")
    @MethodSource("provideMultipleShardScenarios")
    void registerFlushStrategy_variousShards_shouldWorkIndependently(String indexName, int shardNum,
                                                                      long sequenceNumber, String description) {
        // Arrange
        final ShardId testShardId = ShardId.of(indexName, shardNum);
        final CheckpointFlushStrategy testStrategy = org.mockito.Mockito.mock(CheckpointFlushStrategy.class);
        when(testStrategy.flush(any())).thenReturn(true);

        // Act
        manager.registerFlushStrategy(testShardId, testStrategy);
        final boolean result = manager.saveCheckpoint(testShardId, sequenceNumber, 1L);

        // Assert
        assertTrue(result, description);
        verify(testStrategy).flush(any());
        assertEquals(sequenceNumber, manager.getLastFlushedCheckpoint(testShardId).orElseThrow().getSequence());
    }

    private static Stream<Arguments> provideMultipleShardScenarios() {
        return Stream.of(
                Arguments.of("index1", 0, 100L, "First shard of index1"),
                Arguments.of("index1", 1, 200L, "Second shard of index1"),
                Arguments.of("index2", 0, 300L, "First shard of index2"),
                Arguments.of("my-index", 5, 500L, "Shard 5 of my-index"),
                Arguments.of("test", 10, 1000L, "Shard 10 of test index")
        );
    }

    @Test
    void forceFlushCheckpoint_shouldUseEpochFromEpochRegistry() {

        // Save a checkpoint (which populates the registry)
        when(flushStrategy.flush(any())).thenReturn(true);
        manager.saveCheckpoint(shardId, 100L, 7L);

        // Reset to track the force flush
        reset(flushStrategy);
        when(flushStrategy.forceFlush(any())).thenReturn(true);

        manager.forceFlushCheckpoint(shardId);

        ArgumentCaptor<ShardReplicationCheckpoint> captor = ArgumentCaptor.forClass(ShardReplicationCheckpoint.class);
        verify(flushStrategy).forceFlush(captor.capture());
        assertEquals(7L, captor.getValue().getEpoch());
        assertEquals(100L, captor.getValue().getSequence());
    }

    @Test
    void cleanupShard_shouldClearEpochRegistry() {
        when(store.incrementEpoch(shardId)).thenReturn(1L);
        manager.incrementEpoch(shardId);

        manager.cleanupShard(shardId, 1L);

        when(flushStrategy.flush(any())).thenReturn(true);
        manager.registerFlushStrategy(shardId, flushStrategy);
        manager.updateFlushCheckpointIfNeeded(routing);

        ArgumentCaptor<ShardReplicationCheckpoint> captor = ArgumentCaptor.forClass(ShardReplicationCheckpoint.class);
        verify(flushStrategy).flush(captor.capture());
        assertEquals(0L, captor.getValue().getEpoch());
    }
}
