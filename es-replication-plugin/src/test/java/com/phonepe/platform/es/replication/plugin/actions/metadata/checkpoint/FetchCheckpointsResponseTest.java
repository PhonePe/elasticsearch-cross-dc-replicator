package com.phonepe.platform.es.replication.plugin.actions.metadata.checkpoint;

import com.phonepe.platform.es.replicator.models.checkpoint.IndexCheckpoints;
import com.phonepe.platform.es.replicator.models.checkpoint.ShardCheckpoint;
import lombok.val;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.support.DefaultShardOperationFailedException;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

import java.util.List;

public class FetchCheckpointsResponseTest extends AbstractWireSerializingTestCase<FetchCheckpointsResponse> {

    @Override
    protected Writeable.Reader<FetchCheckpointsResponse> instanceReader() {
        return FetchCheckpointsResponse::new;
    }

    @Override
    protected FetchCheckpointsResponse createTestInstance() {
        val indexName = "test-index";
        val exception = new ElasticsearchException(new NullPointerException());
        return new FetchCheckpointsResponse(
                3, 2, 1,
                List.of(new DefaultShardOperationFailedException(indexName, 2, exception)),
                List.of(new IndexCheckpoints(indexName, List.of(new ShardCheckpoint(indexName, "UUID", 0, 100, 100, 100, 100, 99),
                        new ShardCheckpoint(indexName, "UUID", 1, 101, 101, 101, 101, 98)))));
    }
}