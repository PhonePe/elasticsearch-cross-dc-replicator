package com.phonepe.platform.es.replicator.models;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.List;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
@JsonIgnoreProperties(ignoreUnknown = true)
public class GetIndexAndShardsMetadataResponse implements ToXContentObject {
    String currentNodeId;
    List<EsIndexMetadata> indexMetadatas;

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();
        builder.field("currentNodeId", currentNodeId);
        builder.field("indexMetadatas", indexMetadatas);
        builder.endObject();
        return builder;
    }

    private static final ObjectParser<GetIndexAndShardsMetadataResponse, Void> PARSER =
            new ObjectParser<>(
                    "getIndexAndShardsMetaDataResponse",
                    false,
                    GetIndexAndShardsMetadataResponse::new
            );


    static {

        PARSER.declareObjectArrayOrNull(GetIndexAndShardsMetadataResponse::setIndexMetadatas, EsIndexMetadata.PARSER,new ParseField("indexMetadatas"));

        PARSER.declareStringOrNull(GetIndexAndShardsMetadataResponse::setCurrentNodeId,new ParseField("currentNodeId"));
    }

    public static GetIndexAndShardsMetadataResponse fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
