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

package com.phonepe.platform.es.replicator.models.checkpoint;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.client.Validatable;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.*;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class AllIndicesCheckpoints implements Writeable, ToXContentObject, Validatable {
    private List<IndexCheckpoints> checkpointsMetadata;

    public static final String CHECKPOINTS_METADATA_FIELD = "checkpointsMetadata";

    @Override
    public void writeTo(final StreamOutput out) throws IOException {
        out.writeList(validCheckpointsMetadata());
    }

    private List<? extends Writeable> validCheckpointsMetadata() {
        return checkpointsMetadata == null ? Collections.emptyList() : checkpointsMetadata;
    }

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();
        builder.field(CHECKPOINTS_METADATA_FIELD, validCheckpointsMetadata());
        builder.endObject();
        return builder;
    }

    private static final ObjectParser<AllIndicesCheckpoints, Void> PARSER =
            new ObjectParser<>(
                    AllIndicesCheckpoints.class.getSimpleName(),
                    false,
                    AllIndicesCheckpoints::new
            );

    static {
        PARSER.declareObjectArray(AllIndicesCheckpoints::setCheckpointsMetadata,
                IndexCheckpoints.PARSER, new ParseField(CHECKPOINTS_METADATA_FIELD));
    }


    public static AllIndicesCheckpoints fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
