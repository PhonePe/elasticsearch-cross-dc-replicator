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
public class AliasAddRequest implements ToXContentObject {
    private String alias;

    private String index;

    private String indexRouting;

    private String searchRouting;

    private Boolean writeIndex;

    private Boolean isHidden;

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field("alias", alias);
        builder.field("index", index);
        if(indexRouting != null)
            builder.field("index_routing", indexRouting);
        if(searchRouting != null)
            builder.field("search_routing", searchRouting);
        if(writeIndex != null)
            builder.field("is_write_index", writeIndex);
        if(isHidden != null)
            builder.field("is_hidden", isHidden);
        builder.endObject();
        return null;
    }
}
