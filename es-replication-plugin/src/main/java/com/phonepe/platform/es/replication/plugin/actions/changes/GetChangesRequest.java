package com.phonepe.platform.es.replication.plugin.actions.changes;

import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.support.single.shard.SingleShardRequest;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.index.shard.ShardId;

import java.io.IOException;

@Data
@NoArgsConstructor
public class GetChangesRequest extends SingleShardRequest<GetChangesRequest> {

    private ShardId shardId;
    private long fromSeqNo;
    private long toSeqNo;
    private long maxBatchSizeInBytes;
    private long maxDocumentSizeInBatch;
    private boolean preferTranslog = false;

    @Builder
    public GetChangesRequest(ShardId shardId, long fromSeqNo, long toSeqNo, long maxBatchSizeInBytes, long maxDocumentSizeInBatch, boolean preferTranslog) {
        super(shardId.getIndexName());
        this.shardId = shardId;
        this.fromSeqNo = fromSeqNo;
        this.toSeqNo = toSeqNo;
        this.maxBatchSizeInBytes = maxBatchSizeInBytes;
        this.maxDocumentSizeInBatch = maxDocumentSizeInBatch;
        this.preferTranslog = preferTranslog;
    }

    public GetChangesRequest(StreamInput in) throws IOException {
        super(in);
        this.shardId = new ShardId(in);
        this.fromSeqNo = in.readLong();
        this.toSeqNo = in.readLong();
        this.maxBatchSizeInBytes = in.readLong();
        this.maxDocumentSizeInBatch = in.readLong();
        this.preferTranslog = in.readBoolean();
    }

    @Override
    public ActionRequestValidationException validate() {
        return validateNonNullIndex();
    }


    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        shardId.writeTo(out);
        out.writeLong(fromSeqNo);
        out.writeLong(toSeqNo);
        out.writeLong(maxBatchSizeInBytes);
        out.writeLong(maxDocumentSizeInBatch);
        out.writeBoolean(preferTranslog);
    }
}
