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

package com.phonepe.platform.es.replication.plugin.actions.metadata.indices;

import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import lombok.*;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.ToXContentFragment;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

@Data
public class FetchIndicesMetadataResponse extends ActionResponse implements ToXContentFragment, Writeable {

    private final List<EsIndexMetadata> indexMetadatas;

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        builder.startObject();
        builder.field("indexMetadatas", indexMetadatas);
        builder.endObject();
        return builder;
    }


    public FetchIndicesMetadataResponse(final StreamInput input) throws IOException {
        super(input);
        this.indexMetadatas = input.readCollectionAsList(EsIndexMetadata::new);
    }

    @Builder
    public FetchIndicesMetadataResponse(final List<EsIndexMetadata> indexMetadatas) {
        this.indexMetadatas = indexMetadatas;
    }

    @Override
    public void writeTo(final StreamOutput out) throws IOException {
        out.writeCollection(indexMetadatas == null
                ? Collections.emptyList()
                : indexMetadatas);
    }
}
