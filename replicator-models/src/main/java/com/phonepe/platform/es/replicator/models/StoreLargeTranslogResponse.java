package com.phonepe.platform.es.replicator.models;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class StoreLargeTranslogResponse implements ToXContentObject {
    private static final String SUCCESS_FIELD = "success";
    private static final String DOCUMENT_ID_FIELD = "documentId";
    private static final String ERROR_MESSAGE_FIELD = "errorMessage";

    private boolean success;
    private String documentId;
    private String errorMessage;

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field(SUCCESS_FIELD, success);
        if (documentId != null) {
            builder.field(DOCUMENT_ID_FIELD, documentId);
        }
        if (errorMessage != null) {
            builder.field(ERROR_MESSAGE_FIELD, errorMessage);
        }
        builder.endObject();
        return builder;
    }

    private static final ObjectParser<StoreLargeTranslogResponse, Void> PARSER =
            new ObjectParser<>(
                    StoreLargeTranslogResponse.class.getSimpleName(),
                    true,
                    StoreLargeTranslogResponse::new
            );

    static {
        PARSER.declareBoolean(StoreLargeTranslogResponse::setSuccess, new ParseField(SUCCESS_FIELD));
        PARSER.declareStringOrNull(StoreLargeTranslogResponse::setDocumentId, new ParseField(DOCUMENT_ID_FIELD));
        PARSER.declareStringOrNull(StoreLargeTranslogResponse::setErrorMessage, new ParseField(ERROR_MESSAGE_FIELD));
    }

    public static StoreLargeTranslogResponse fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
