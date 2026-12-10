package com.phonepe.platform.es.replicator.models;

import lombok.*;
import org.elasticsearch.xcontent.*;

import java.io.IOException;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
@ToString
public class EsCreateIndexResponse implements ToXContentObject {

    private boolean success;

    private static final String SUCCESS_FIELD = "success";

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();
        builder.field(SUCCESS_FIELD, success);
        builder.endObject();
        return builder;
    }

    private static final ObjectParser<EsCreateIndexResponse, Void> PARSER =
            new ObjectParser<>(
                    EsCreateIndexResponse.class.getSimpleName(),
                    true,
                    EsCreateIndexResponse::new
            );

    static {
        PARSER.declareBoolean(EsCreateIndexResponse::setSuccess,  new ParseField(SUCCESS_FIELD));
    }

    public static EsCreateIndexResponse fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
