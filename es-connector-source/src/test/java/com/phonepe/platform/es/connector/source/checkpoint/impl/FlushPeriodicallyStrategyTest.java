package com.phonepe.platform.es.connector.source.checkpoint.impl;

import com.phonepe.platform.es.connector.source.checkpoint.config.impl.FlushPeriodicallyStrategyConfig;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpoint;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpointStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.any;


@ExtendWith(MockitoExtension.class)
class FlushPeriodicallyStrategyTest {

    @Mock
    private ShardReplicationCheckpointStore checkpointStore;
    @Mock
    private FlushPeriodicallyStrategyConfig config;

    @InjectMocks
    private FlushPeriodicallyStrategy strategy;

    @Mock
    private ShardReplicationCheckpoint checkpoint;

    @Test
    void flush_shouldFlushWhenIntervalPassedAndSaveSucceeds() {
        //Arrange
        when(config.getIntervalInSecs()).thenReturn(10L);
        when(checkpointStore.saveCheckpoint(checkpoint)).thenReturn(true);

        //Act
        final boolean result = strategy.flush(checkpoint);

        //Assert
        assertTrue(result);
        verify(checkpointStore, times(1)).saveCheckpoint(checkpoint);
    }

    @Test
    void flush_shouldNotFlushWhenIntervalNotPassed() {
        //Arrange
        when(config.getIntervalInSecs()).thenReturn(Long.MAX_VALUE);

        //Act
        final boolean result = strategy.flush(checkpoint);

        //Assert
        assertFalse(result);
        verify(checkpointStore, never()).saveCheckpoint(any());
    }

    @Test
    void flush_shouldNotUpdateTimestampIfSaveFails() {
        //Arrange
        when(config.getIntervalInSecs()).thenReturn(10L);
        when(checkpointStore.saveCheckpoint(checkpoint)).thenReturn(false);

        //Act
        final boolean result = strategy.flush(checkpoint);

        //Assert
        assertFalse(result);
        verify(checkpointStore, times(1)).saveCheckpoint(checkpoint);
    }
}

