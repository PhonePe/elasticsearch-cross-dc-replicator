package com.phonepe.platform.es.replicator.models.checkpoint;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.*;

import java.io.IOException;
import java.util.List;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class IndexCheckpoints implements Writeable, ToXContentObject {
    private String indexName;

    private List<ShardCheckpoint> shardsCheckpointMetadata;

    public static final String INDEX_NAME_FIELD = "indexName";
    public static final String INDEX_UUID_FIELD = "indexUUID";
    public static final String SHARDS_CHECKPOINT_METADATA_FIELD = "shardsCheckpointMetadata";

    @Override
    public void writeTo(final StreamOutput out) throws IOException {
        out.writeString(indexName);
        out.writeCollection(shardsCheckpointMetadata);
    }

    public IndexCheckpoints(final StreamInput in) throws IOException {
        this.indexName = in.readString();
        this.shardsCheckpointMetadata = in.readCollectionAsList(ShardCheckpoint::new);
    }

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();
        builder.field(INDEX_NAME_FIELD, indexName);
        builder.field(SHARDS_CHECKPOINT_METADATA_FIELD, shardsCheckpointMetadata);
        builder.endObject();
        return builder;
    }

    public static final ObjectParser<IndexCheckpoints, Void> PARSER =
            new ObjectParser<>(
                    IndexCheckpoints.class.getSimpleName(),
                    false,
                    IndexCheckpoints::new
            );

    static {
        PARSER.declareString(IndexCheckpoints::setIndexName,  new ParseField(INDEX_NAME_FIELD));
        PARSER.declareObjectArray(IndexCheckpoints::setShardsCheckpointMetadata,
                ShardCheckpoint.PARSER, new ParseField(SHARDS_CHECKPOINT_METADATA_FIELD));
    }


    public static IndexCheckpoints fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
