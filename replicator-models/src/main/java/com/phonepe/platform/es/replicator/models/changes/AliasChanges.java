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
public class AliasChanges implements ToXContentObject {
    private AliasRemoveRequest remove;

    private AliasAddRequest add;

    @Override
    public XContentBuilder toXContent(XContentBuilder xContentBuilder, Params params) throws IOException {
        xContentBuilder.startObject();
        if(remove != null)
            xContentBuilder.field("remove", remove);
        if(add != null)
            xContentBuilder.field("add", add);
        xContentBuilder.endObject();
        return xContentBuilder;
    }
}
