package com.phonepe.platform.es.replicator.models.checkpoint;

import lombok.*;

import java.util.List;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class IndexReplicationCheckpointsResetRequest {
    private String indexName;

    private List<ShardCheckpoint> checkpoints;


    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    @Builder
    public static class ShardCheckpoint {
        private int shardId;

        private long sequenceNo;
    }

}
