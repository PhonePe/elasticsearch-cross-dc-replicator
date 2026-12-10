package com.phonepe.platform.es.connector.source.store;

import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.extern.jackson.Jacksonized;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
@Jacksonized
public class IndexReplicationCheckpoint {

    String indexName;
    List<ShardReplicationCheckpoint> shardReplicationCheckpoints;
}
