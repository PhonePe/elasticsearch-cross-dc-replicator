package com.phonepe.platform.es.replicator.models.changes;

import lombok.Builder;
import lombok.Data;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.List;

@Data
@Builder
public class AliasAction implements ToXContentObject {
    private List<AliasChanges> actions;

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field("actions", actions);
        builder.endObject();
        return builder;
    }
}
