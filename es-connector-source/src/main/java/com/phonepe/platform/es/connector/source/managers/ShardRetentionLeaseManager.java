package com.phonepe.platform.es.connector.source.managers;

import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.source.exceptions.RetentionLeaseRenewFailedException;
import com.phonepe.platform.es.connector.source.metrics.SourceMetricsHandler;
import com.phonepe.platform.es.connector.source.models.ShardReplicateRequest;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewRetentionLeaseRequest;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class ShardRetentionLeaseManager {
    private final ESClient esClient;

    private final ShardReplicateRequest shardReplicateRequest;

    private final ReplicatorClusterInfo replicatorClusterInfo;

    private final SourceMetricsHandler sourceMetricsHandler;

    private long lastRenewedSequenceNumber;

    public ShardRetentionLeaseManager(final ESClient esClient,
                                      final ShardReplicateRequest shardReplicateRequest,
                                      final ReplicatorClusterInfo replicatorClusterInfo,
                                      final SourceMetricsHandler sourceMetricsHandler) {
        this.esClient = esClient;
        this.shardReplicateRequest = shardReplicateRequest;
        this.replicatorClusterInfo = replicatorClusterInfo;
        this.sourceMetricsHandler = sourceMetricsHandler;
        this.lastRenewedSequenceNumber = -2L; // initialize to -2 so that first renewal happens for zk checkpoint -1
    }


    public synchronized void renewLease(final long sequenceNumber) {
        try {
            if (sequenceNumber >= lastRenewedSequenceNumber) {
                esClient.addOrRenewRetentionLease(AddOrRenewRetentionLeaseRequest.builder()
                        .clusterId(replicatorClusterInfo.getClusterId())
                        .shardId(shardReplicateRequest.getEsShardId().getId())
                        .retainingSequenceNumber(sequenceNumber)
                        .indexName(shardReplicateRequest.getIndexMetadata().getIndexName())
                        .indexUUID(shardReplicateRequest.getIndexMetadata().getIndexUUID())
                        .build());
                lastRenewedSequenceNumber = sequenceNumber;
                sourceMetricsHandler.recordRetentionLeaseRenewal(shardReplicateRequest.getIndexMetadata().getIndexName(),
                        shardReplicateRequest.getEsShardId().getId(), sequenceNumber);
                log.info("Renewed retention lease for shard: {} at seq no: {}", shardReplicateRequest.getShardId(), sequenceNumber);
            } else {
                log.debug("Skipping retention lease renewal for shard: {} at seq no: {} last renewed sequence number: {}",
                        shardReplicateRequest.getShardId(), sequenceNumber, lastRenewedSequenceNumber);
            }
        } catch (final Exception e) {
            log.error("Failed to renew lease for shard: {} to seq no: {} due to ", shardReplicateRequest.getShardId(), sequenceNumber, e);
            throw new RetentionLeaseRenewFailedException(
                    String.format("Failed to renew retention lease for shard: %s at sequence: %s - %s",
                            shardReplicateRequest.getShardId(), sequenceNumber, e.getMessage()),
                    e);
        }
    }
}
