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

package com.phonepe.platform.es.replicator.models;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.*;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
@JsonIgnoreProperties(ignoreUnknown = true)
public class SerializedTranslog implements ToXContentObject, Writeable, Writeable.Reader<SerializedTranslog> {
    private static final String TRANSLOG_BYTES_FIELD = "translogBytes";
    private static final String SEQNO_FIELD = "seqNo";
    private static final String PRIMARY_TERM_FIELD = "primaryTerm";
    private static final String OPTYPE_FIELD = "opType";
    private static final Logger log = LoggerFactory.getLogger(SerializedTranslog.class);

    @SerializableField
    String translogBytes;

    @SerializableField
    long seqNo;

    @SerializableField
    long primaryTerm;

    @SerializableField
    String opType;

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();
        builder.field(TRANSLOG_BYTES_FIELD, translogBytes);
        builder.field(SEQNO_FIELD, seqNo);
        builder.field(PRIMARY_TERM_FIELD, primaryTerm);
        builder.field(OPTYPE_FIELD, opType);
        builder.endObject();
        return builder;
    }

    @Override
    public void writeTo(final StreamOutput streamOutput) throws IOException {
        streamOutput.writeLong(seqNo);
        streamOutput.writeString(opType);
        streamOutput.writeString(translogBytes);
    }

    @Override
    public SerializedTranslog read(final StreamInput streamInput) throws IOException {
        this.setSeqNo(streamInput.readLong());
        this.setOpType(streamInput.readString());
        this.setTranslogBytes(streamInput.readString());
        return this;
    }

    @Override
    @JsonIgnore
    public boolean isFragment() {
        return false;
    }

    public static SerializedTranslog readFrom(final StreamInput input) throws IOException {
        SerializedTranslog translog = new SerializedTranslog();
        translog.read(input);
        return translog;
    }

    static final ObjectParser<SerializedTranslog, Void> PARSER =
            new ObjectParser<>(
                    "serializedtranslog",
                    false,
                    SerializedTranslog::new
            );

    static {
        PARSER.declareString(SerializedTranslog::setTranslogBytes, new ParseField(TRANSLOG_BYTES_FIELD));
        PARSER.declareLong(SerializedTranslog::setSeqNo, new ParseField(SEQNO_FIELD));
        PARSER.declareLong(SerializedTranslog::setPrimaryTerm, new ParseField(PRIMARY_TERM_FIELD));
        PARSER.declareString(SerializedTranslog::setOpType, new ParseField(OPTYPE_FIELD));
    }

    public static SerializedTranslog fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
