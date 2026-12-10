package com.phonepe.platform.es.replication.plugin.actions.metadata.checkpoint;

import com.phonepe.platform.es.replicator.models.checkpoint.IndexCheckpoints;
import lombok.*;
import org.elasticsearch.action.support.DefaultShardOperationFailedException;
import org.elasticsearch.action.support.broadcast.BroadcastResponse;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.*;

import java.io.IOException;
import java.util.List;

@Data
@NoArgsConstructor
public class FetchCheckpointsResponse extends BroadcastResponse implements ToXContentFragment, Writeable {

    private List<IndexCheckpoints> checkpointsMetadata;

    public static final String CHECKPOINTS_METADATA_FIELD = "checkpointsMetadata";

    public FetchCheckpointsResponse(StreamInput in) throws IOException {
        super(in);
        this.checkpointsMetadata = in.readList(IndexCheckpoints::new);
    }

    public FetchCheckpointsResponse(int totalShards,
                                    int successfulShards,
                                    int failedShards,
                                    List<DefaultShardOperationFailedException> shardFailures,
                                    List<IndexCheckpoints> checkpointsMetadata) {
        super(totalShards, successfulShards, failedShards, shardFailures);
        this.checkpointsMetadata = checkpointsMetadata;
    }

    @Builder
    public FetchCheckpointsResponse(List<IndexCheckpoints> checkpointsMetadata) {
        this.checkpointsMetadata = checkpointsMetadata;
    }


    @Override
    public void writeTo(final StreamOutput out) throws IOException {
        super.writeTo(out); //TODO: check why it was missing
        out.writeList(checkpointsMetadata);
    }

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();
        builder.field(CHECKPOINTS_METADATA_FIELD, checkpointsMetadata);
        builder.endObject();
        return builder;
    }

    private static final ObjectParser<FetchCheckpointsResponse, Void> PARSER =
            new ObjectParser<>(
                    FetchCheckpointsResponse.class.getSimpleName(),
                    false,
                    FetchCheckpointsResponse::new
            );

    static {
        PARSER.declareObjectArray(FetchCheckpointsResponse::setCheckpointsMetadata,
                IndexCheckpoints.PARSER, new ParseField(CHECKPOINTS_METADATA_FIELD));
    }


    public static FetchCheckpointsResponse fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }

    @Override
    public boolean isFragment() {
        return super.isFragment();
    }
}
