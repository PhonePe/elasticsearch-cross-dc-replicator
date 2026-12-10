package com.phonepe.platform.es.replicator.models;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.*;
import org.elasticsearch.xcontent.*;

import java.io.IOException;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor(access = AccessLevel.PUBLIC)
@JsonIgnoreProperties(ignoreUnknown = true)
public class UpdateSettingsResponse implements ToXContentObject {
    private static final String SUCCESS_FIELD = "success";
    private static final String ERROR_MESSAGE_FIELD = "errorMessage";
    private static final String ERROR_CODE_FIELD = "errorCode";

    private boolean success;
    private String errorMessage;
    private ErrorCode errorCode;

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();
        builder.field(SUCCESS_FIELD, success);
        builder.field(ERROR_MESSAGE_FIELD, errorMessage);
        builder.field(ERROR_CODE_FIELD, errorCode);
        builder.endObject();
        return builder;
    }

    private static final ObjectParser<UpdateSettingsResponse, Void> PARSER =
            new ObjectParser<>(
                    "UpdateSettingsResponse",
                    false,
                    UpdateSettingsResponse::new
            );

    static {
        PARSER.declareBoolean(UpdateSettingsResponse::setSuccess, new ParseField(SUCCESS_FIELD));
        PARSER.declareStringOrNull(UpdateSettingsResponse::setErrorMessage, new ParseField(ERROR_MESSAGE_FIELD));
        PARSER.declareStringOrNull((x, y) -> {
            if (y != null) x.setErrorCode(ErrorCode.valueOf(y));
        }, new ParseField(ERROR_CODE_FIELD));
    }

    public static UpdateSettingsResponse fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}

