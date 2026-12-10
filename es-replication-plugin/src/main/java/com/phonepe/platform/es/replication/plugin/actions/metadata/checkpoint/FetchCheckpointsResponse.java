package com.phonepe.platform.es.replication.plugin.actions.metadata.checkpoint;

import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;
import static org.elasticsearch.xcontent.ConstructingObjectParser.optionalConstructorArg;

import com.phonepe.platform.es.replication.plugin.utils.BroadcastResponseParserUtils;
import com.phonepe.platform.es.replicator.models.checkpoint.IndexCheckpoints;
import java.util.Arrays;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.Setter;
import org.elasticsearch.action.support.DefaultShardOperationFailedException;
import org.elasticsearch.action.support.broadcast.BaseBroadcastResponse;
import org.elasticsearch.action.support.broadcast.BroadcastResponse;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.*;

import java.io.IOException;
import java.util.List;

@Getter
@Setter
@EqualsAndHashCode
@SuppressWarnings("java:S110") // This class has 6 parents which is greater than 5 authorized.
public class FetchCheckpointsResponse extends BroadcastResponse implements ToXContentFragment, Writeable {

    private final List<IndexCheckpoints> checkpointsMetadata;

    public static final String CHECKPOINTS_METADATA_FIELD = "checkpointsMetadata";

    public FetchCheckpointsResponse(StreamInput in) throws IOException {
        super(in);
        this.checkpointsMetadata = in.readCollectionAsList(IndexCheckpoints::new);
    }

    public FetchCheckpointsResponse(int totalShards,
                                    int successfulShards,
                                    int failedShards,
                                    List<DefaultShardOperationFailedException> shardFailures,
                                    List<IndexCheckpoints> checkpointsMetadata) {
        super(totalShards, successfulShards, failedShards, shardFailures);
        this.checkpointsMetadata = checkpointsMetadata;
    }

    @Override
    public void writeTo(final StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeCollection(checkpointsMetadata);
    }


    @Override
    protected void addCustomXContentFields(XContentBuilder builder, Params params) throws IOException {
        builder.field(CHECKPOINTS_METADATA_FIELD, checkpointsMetadata);
    }


    static final ConstructingObjectParser<FetchCheckpointsResponse, Void> PARSER = new ConstructingObjectParser<>(
            FetchCheckpointsResponse.class.getSimpleName(),
            false,
            arg -> {
                BaseBroadcastResponse response = (BaseBroadcastResponse) arg[0];
                return new FetchCheckpointsResponse(
                        response.getTotalShards(),
                        response.getSuccessfulShards(),
                        response.getFailedShards(),
                        Arrays.asList(response.getShardFailures()),
                        (List<IndexCheckpoints>) arg[1]
                );
            }
    );

    static {
        BroadcastResponseParserUtils.declareBroadcastFields(PARSER);
        PARSER.declareObjectArray(constructorArg(),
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
