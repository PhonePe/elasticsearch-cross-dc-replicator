package com.phonepe.platform.es.replicator.models.metadata.impl;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import com.phonepe.platform.es.replicator.models.metadata.Metadata;
import com.phonepe.platform.es.replicator.models.metadata.MetadataType;
import com.phonepe.platform.es.replicator.models.metadata.MetadataVisitor;
import lombok.Builder;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;


@Getter
@Setter
@ToString
@JsonIgnoreProperties(ignoreUnknown = true)
public class IndexMetadata extends Metadata implements ToXContentObject, Writeable {
    private EsIndexMetadata esIndexMetadata;


    public IndexMetadata() {
        super(MetadataType.INDEX);
    }

    @Builder
    @JsonCreator(mode = JsonCreator.Mode.PROPERTIES)
    public IndexMetadata(@JsonProperty("indexMetadata") EsIndexMetadata indexMetadata) {
        this();
        this.esIndexMetadata = indexMetadata;
    }

    @Override
    public <T> T accept(final MetadataVisitor<T> visitor) {
        return visitor.visit(this);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        esIndexMetadata.writeTo(out);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field("indexMetaData", esIndexMetadata);
        builder.endObject();
        return builder;
    }

    public static final ObjectParser<IndexMetadata, Void> PARSER =
            new ObjectParser<>(
                    "indexMetadata",
                    false,
                    IndexMetadata::new
            );

    static {
        PARSER.declareObject(IndexMetadata::setEsIndexMetadata, EsIndexMetadata.PARSER, new ParseField("esIndexMetaData"));
    }

    public static IndexMetadata fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }

}
