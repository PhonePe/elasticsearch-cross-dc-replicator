package com.phonepe.platform.es.replicator.models.changes;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Builder;
import lombok.Data;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
@Data
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class AliasRemoveRequest implements ToXContentObject {

    private String alias;

    private String index;

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field("alias", alias);
        builder.field("index", index);
        builder.endObject();
        return null;
    }
}
