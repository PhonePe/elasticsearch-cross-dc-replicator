package com.phonepe.platform.es.replicator.models;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Model representing the document stored in .replication.large_translogs index.
 * This is the actual structure that gets persisted in Elasticsearch.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class StoredLargeTranslogDocument {

    public static final String STORED_AT_FIELD = "storedAt";

    private String indexName;
    private int shardId;
    private EsGetTranslogChangesResponse translogResponse;
    private long storedAt;
}

