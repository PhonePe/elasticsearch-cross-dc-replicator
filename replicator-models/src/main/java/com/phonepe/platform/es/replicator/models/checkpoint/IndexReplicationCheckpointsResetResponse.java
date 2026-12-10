package com.phonepe.platform.es.replicator.models.checkpoint;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class IndexReplicationCheckpointsResetResponse {
    private String indexName;

    private List<ShardCheckpointResetResult> result;
}
