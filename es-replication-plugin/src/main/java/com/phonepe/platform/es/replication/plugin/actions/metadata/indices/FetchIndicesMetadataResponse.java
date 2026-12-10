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
