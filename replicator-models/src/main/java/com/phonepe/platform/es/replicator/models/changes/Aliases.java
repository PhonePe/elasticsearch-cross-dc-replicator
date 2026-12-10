package com.phonepe.platform.es.replicator.models.changes;

import com.phonepe.platform.es.replicator.models.EsAliasMetadata;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Aliases implements ToXContentObject {
    private List<EsAliasMetadata> aliasMetadataList;

    @Override
    public XContentBuilder toXContent(XContentBuilder xContentBuilder, Params params) throws IOException {
        xContentBuilder.startObject();
        xContentBuilder.field("aliases", aliasMetadataList);
        xContentBuilder.endObject();
        return xContentBuilder;
    }
}