/*
 *  Copyright (c) 2024 Original Author(s), PhonePe India Pvt. Ltd.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package com.phonepe.platform.es.replicator.models.leases;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.client.Validatable;
import org.elasticsearch.xcontent.*;

import java.io.IOException;

@Builder
@Data
@AllArgsConstructor
@NoArgsConstructor
public class AddOrRenewLeaseResponse implements ToXContentObject, Validatable {
    private boolean success;
    private Result result;
    private String errorMessage;

    private static final String SUCCESS_NAME = "success";
    private static final String RESULT_NAME = "result";
    private static final String ERROR_MESSAGE_NAME = "errorMessage";

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field(SUCCESS_NAME, success);
        builder.field(RESULT_NAME, result.name());
        builder.field(ERROR_MESSAGE_NAME, errorMessage);
        builder.endObject();
        return builder;
    }

    private static final ObjectParser<AddOrRenewLeaseResponse, Void> PARSER =
            new ObjectParser<>(
                    AddOrRenewLeaseResponse.class.getSimpleName(),
                    true,
                    AddOrRenewLeaseResponse::new
            );

    static {
        PARSER.declareBoolean(AddOrRenewLeaseResponse::setSuccess, new ParseField(SUCCESS_NAME));
        PARSER.declareString((response, strResult) -> response.setResult(Result.valueOf(strResult)),  new ParseField(RESULT_NAME));
        PARSER.declareStringOrNull(AddOrRenewLeaseResponse::setErrorMessage, new ParseField(ERROR_MESSAGE_NAME));
    }

    public static AddOrRenewLeaseResponse fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }


    public enum Result {
        ADDED,

        RENEWED,

        INVALID_RETAINING_SEQNO,

        UNKNOWN
    }
}
