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

package com.phonepe.platform.es.connector.source.managers;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.source.exceptions.RetentionLeaseRenewFailedException;
import com.phonepe.platform.es.connector.source.metrics.SourceMetricsHandler;
import com.phonepe.platform.es.connector.source.models.ShardReplicateRequest;
import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import com.phonepe.platform.es.replicator.models.EsShardRouting;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewRetentionLeaseRequest;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class ShardRetentionLeaseManagerTest {

    @Mock
    private ESClient esClient;

    @Mock
    private SourceMetricsHandler sourceMetricsHandler;

    @Mock
    private ReplicatorClusterInfo replicatorClusterInfo;

    private ShardRetentionLeaseManager leaseManager;
    private ShardReplicateRequest shardReplicateRequest;

    private static final String INDEX_NAME = "test-index";
    private static final String INDEX_UUID = "test-uuid-123";
    private static final int SHARD_ID_INT = 0;
    private static final String NODE_ID = "node-1";
    private static final String CLUSTER_ID = "test-cluster";

    @BeforeEach
    void setUp() {
        // Arrange
        final EsIndexMetadata indexMetadata = EsIndexMetadata.builder()
                .indexName(INDEX_NAME)
                .indexUUID(INDEX_UUID)
                .build();

        final EsShardRouting shardRouting = EsShardRouting.builder()
                .indexName(INDEX_NAME)
                .shardId(SHARD_ID_INT)
                .nodeId(NODE_ID)
                .primary(true)
                .state("STARTED")
                .active(true)
                .assignedToNode(true)
                .build();

        shardReplicateRequest = ShardReplicateRequest.builder()
                .indexMetadata(indexMetadata)
                .shardRouting(shardRouting)
                .currentNodeId(NODE_ID)
                .build();

        leaseManager = new ShardRetentionLeaseManager(
                esClient,
                shardReplicateRequest,
                replicatorClusterInfo,
                sourceMetricsHandler
        );
    }

    @Test
    void testRenewLeaseSuccessfully() throws Exception {
        // Arrange
        when(replicatorClusterInfo.getClusterId()).thenReturn(CLUSTER_ID);
        final long sequenceNumber = 100L;

        // Act
        leaseManager.renewLease(sequenceNumber);

        // Assert
        final ArgumentCaptor<AddOrRenewRetentionLeaseRequest> captor =
                ArgumentCaptor.forClass(AddOrRenewRetentionLeaseRequest.class);
        verify(esClient).addOrRenewRetentionLease(captor.capture());

        final AddOrRenewRetentionLeaseRequest request = captor.getValue();
        assertEquals(CLUSTER_ID, request.getClusterId());
        assertEquals(SHARD_ID_INT, request.getShardId());
        assertEquals(sequenceNumber, request.getRetainingSequenceNumber());
        assertEquals(INDEX_NAME, request.getIndexName());
        assertEquals(INDEX_UUID, request.getIndexUUID());

        verify(sourceMetricsHandler).recordRetentionLeaseRenewal(INDEX_NAME, SHARD_ID_INT, sequenceNumber);
    }


    @ParameterizedTest
    @ValueSource(longs = {0L, 50L, 100L, 1000L, 10000L, Long.MAX_VALUE})
    void testRenewLeaseWithVariousSequenceNumbers(final long sequenceNumber) throws Exception {
        // Arrange & Act
        leaseManager.renewLease(sequenceNumber);

        // Assert
        verify(esClient).addOrRenewRetentionLease(any());
        verify(sourceMetricsHandler).recordRetentionLeaseRenewal(INDEX_NAME, SHARD_ID_INT, sequenceNumber);
    }

    @ParameterizedTest
    @MethodSource("provideSequenceNumberPairs")
    void testRenewLeaseMultipleTimes(final long firstSeqNo, final long secondSeqNo, final boolean shouldRenewSecond) throws Exception {
        // Arrange
        leaseManager.renewLease(firstSeqNo);

        // Act
        leaseManager.renewLease(secondSeqNo);

        // Assert
        if (shouldRenewSecond) {
            verify(esClient, times(2)).addOrRenewRetentionLease(any());
            verify(sourceMetricsHandler, times(1)).recordRetentionLeaseRenewal(shardReplicateRequest.getEsShardId().getIndexName(), shardReplicateRequest.getEsShardId().getId(), firstSeqNo);
            verify(sourceMetricsHandler, times(1)).recordRetentionLeaseRenewal(shardReplicateRequest.getEsShardId().getIndexName(), shardReplicateRequest.getEsShardId().getId(), secondSeqNo);
        } else {
            verify(esClient, times(1)).addOrRenewRetentionLease(any());
            verify(sourceMetricsHandler, times(1)).recordRetentionLeaseRenewal(shardReplicateRequest.getEsShardId().getIndexName(), shardReplicateRequest.getEsShardId().getId(), firstSeqNo);
        }
    }

    private static Stream<Arguments> provideSequenceNumberPairs() {
        return Stream.of(
                // firstSeqNo, secondSeqNo, shouldRenewSecond
                Arguments.of(100L, 200L, true),   // Increasing - should renew
                Arguments.of(100L, 50L, false),   // Decreasing - should NOT renew
                Arguments.of(-1L, 0L, true),      // From -1 to 0 - should renew
                Arguments.of(0L, 1L, true),       // From 0 to 1 - should renew
                Arguments.of(1000L, 999L, false), // Decreasing - should NOT renew
                Arguments.of(Long.MAX_VALUE - 1, Long.MAX_VALUE, true) // Max value - should renew
        );
    }

    @Test
    void testRenewLeaseSequentiallyIncreasingSequenceNumbers() throws Exception {
        // Arrange & Act
        final long[] sequenceNumbers = {-1L, 0L, 50L, 100L, 150L, 200L};

        for (final long seqNo : sequenceNumbers) {
            leaseManager.renewLease(seqNo);
        }

        // Assert
        verify(esClient, times(sequenceNumbers.length)).addOrRenewRetentionLease(any());
        for (final long seqNo : sequenceNumbers) {
            verify(sourceMetricsHandler).recordRetentionLeaseRenewal(INDEX_NAME, SHARD_ID_INT, seqNo);
        }
    }

    @Test
    void testRenewLeaseMetricIsNotRecordedOnFailure() throws Exception {
        // Arrange
        final long sequenceNumber = 100L;
        doThrow(new RuntimeException("Test failure")).when(esClient).addOrRenewRetentionLease(any());

        // Act & Assert
        assertThrows(RetentionLeaseRenewFailedException.class, () -> leaseManager.renewLease(sequenceNumber));
        verify(sourceMetricsHandler, never()).recordRetentionLeaseRenewal(any(), anyInt(), anyLong());
    }

    @Test
    void testRenewLeaseRequestContainsCorrectShardInformation() throws Exception {
        // Arrange
        when(replicatorClusterInfo.getClusterId()).thenReturn(CLUSTER_ID);
        final long sequenceNumber = 12345L;

        // Act
        leaseManager.renewLease(sequenceNumber);

        // Assert
        final ArgumentCaptor<AddOrRenewRetentionLeaseRequest> captor =
                ArgumentCaptor.forClass(AddOrRenewRetentionLeaseRequest.class);
        verify(esClient).addOrRenewRetentionLease(captor.capture());

        final AddOrRenewRetentionLeaseRequest request = captor.getValue();
        assertEquals(CLUSTER_ID, request.getClusterId());
        assertEquals(INDEX_NAME, request.getIndexName());
        assertEquals(INDEX_UUID, request.getIndexUUID());
        assertEquals(SHARD_ID_INT, request.getShardId());
        assertEquals(sequenceNumber, request.getRetainingSequenceNumber());
    }

    @Test
    void testDoesNotRenewLeaseWithSequenceNumberLessThanMinusOne() throws Exception {
        // Arrange & Act
        leaseManager.renewLease(-3L);

        // Assert
        verify(esClient, never()).addOrRenewRetentionLease(any());
        verify(sourceMetricsHandler, never()).recordRetentionLeaseRenewal(INDEX_NAME, SHARD_ID_INT, -2L);
    }

    @Test
    void testRenewLeaseWithSameSequenceNumber() throws Exception {
        // Arrange & Act
        leaseManager.renewLease(1);
        leaseManager.renewLease(1);

        // Assert
        verify(esClient, times(2)).addOrRenewRetentionLease(any());
        verify(sourceMetricsHandler, times(2)).recordRetentionLeaseRenewal(INDEX_NAME, SHARD_ID_INT, 1);
    }

    @ParameterizedTest
    @MethodSource("provideBoundarySequenceNumbers")
    void testRenewLeaseWithBoundarySequenceNumbers(final long sequenceNumber, final String description) throws Exception {
        // Arrange & Act
        leaseManager.renewLease(sequenceNumber);

        // Assert
        verify(esClient).addOrRenewRetentionLease(any());
        verify(sourceMetricsHandler).recordRetentionLeaseRenewal(INDEX_NAME, SHARD_ID_INT, sequenceNumber);
    }

    private static Stream<Arguments> provideBoundarySequenceNumbers() {
        return Stream.of(
                Arguments.of(-1L, "Typical initial checkpoint"),
                Arguments.of(0L, "Zero value"),
                Arguments.of(1L, "First positive value"),
                Arguments.of(Long.MAX_VALUE, "Maximum long value")
        );
    }


    @Test
    void testRenewLeaseAfterFailureCanSucceedOnRetry() throws Exception {
        // Arrange
        final long sequenceNumber = 100L;
        doThrow(new RuntimeException("First attempt fails"))
                .doNothing()
                .when(esClient).addOrRenewRetentionLease(any());

        // Act
        assertThrows(RetentionLeaseRenewFailedException.class, () -> leaseManager.renewLease(sequenceNumber));

        // Create new manager instance to retry (simulating retry scenario)
        final ShardRetentionLeaseManager retryManager = new ShardRetentionLeaseManager(
                esClient,
                shardReplicateRequest,
                replicatorClusterInfo,
                sourceMetricsHandler
        );

        retryManager.renewLease(sequenceNumber);

        // Assert
        verify(esClient, times(2)).addOrRenewRetentionLease(any());
        verify(sourceMetricsHandler, times(1)).recordRetentionLeaseRenewal(INDEX_NAME, SHARD_ID_INT, sequenceNumber);
    }
}

