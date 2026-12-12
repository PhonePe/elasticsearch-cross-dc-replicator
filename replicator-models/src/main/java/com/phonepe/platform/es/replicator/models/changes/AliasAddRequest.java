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
