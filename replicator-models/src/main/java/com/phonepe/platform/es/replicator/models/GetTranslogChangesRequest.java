package com.phonepe.platform.es.replicator.models;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class GetTranslogChangesRequest implements ToXContentObject {
    String indexName;
    String indexUUID;
    int shardId;

    long fromSeqNo;

    long maxBatchSizeInBytes;

    long maxDocumentSizeInBatch;

    long toSeqNo;
    boolean legacyTranslogSupportEnabled = false;

    @Override
    public XContentBuilder toXContent(final XContentBuilder xContentBuilder, final Params params) throws IOException {
        return null;
    }
}
