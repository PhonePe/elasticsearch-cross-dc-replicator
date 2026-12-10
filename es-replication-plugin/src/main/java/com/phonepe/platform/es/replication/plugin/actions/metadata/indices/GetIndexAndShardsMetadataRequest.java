package com.phonepe.platform.es.replication.plugin.actions.metadata.indices;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.extern.jackson.Jacksonized;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.support.master.info.ClusterInfoRequest;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.*;

import java.io.IOException;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Jacksonized
@Builder
@SuppressWarnings("java:S110") // Inheritance depth > 5 is caused by the mandatory ES hierarchy
public class GetIndexAndShardsMetadataRequest extends ClusterInfoRequest<GetIndexAndShardsMetadataRequest> implements ToXContentObject, Writeable {

    String indexName;
    String indexUuid;
    private static final String INDEXNAME_FIELD = "indexName";
    private static final String INDEX_UUID_FIELD = "indexUuid";


    public GetIndexAndShardsMetadataRequest(StreamInput input) throws IOException {
        this.indexName = input.readOptionalString();
        this.indexUuid = input.readOptionalString();
    }

    @Override
    public ActionRequestValidationException validate() {
        return null;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        //TODO: check why super.writeTo(out) is missing, is it because input is not set for super ?
        out.writeOptionalString(indexName);
        out.writeOptionalString(indexUuid);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field(INDEXNAME_FIELD, indexName);
        builder.field(INDEX_UUID_FIELD, indexUuid);
        builder.endObject();
        return builder;
    }


    private static final ObjectParser<GetIndexAndShardsMetadataRequest, Void> PARSER =
            new ObjectParser<>(
                    "getIndexAndShardMetaDataRequest",
                    false, GetIndexAndShardsMetadataRequest::new
            );

    static {
        PARSER.declareStringOrNull(GetIndexAndShardsMetadataRequest::setIndexName, new ParseField(INDEXNAME_FIELD));
        PARSER.declareStringOrNull(GetIndexAndShardsMetadataRequest::setIndexUuid, new ParseField(INDEX_UUID_FIELD));
    }

    public static GetIndexAndShardsMetadataRequest fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
