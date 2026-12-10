package com.phonepe.platform.es.replicator.models.leases;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.xcontent.*;

import java.io.IOException;
import java.util.List;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class AddOrRenewLatestShardRetentionLeaseSequenceResult implements ToXContentObject {
    private List<ShardLeaseApplyResult> result;

    private static final String RESULT_FIELD = "result";

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field(RESULT_FIELD, result);
        builder.endObject();
        return builder;
    }

    public static final ObjectParser<AddOrRenewLatestShardRetentionLeaseSequenceResult, Void> PARSER =
            new ObjectParser<>(
                    AddOrRenewLatestShardRetentionLeaseSequenceResult.class.getSimpleName(),
                    false,
                    AddOrRenewLatestShardRetentionLeaseSequenceResult::new
            );

    static {
        PARSER.declareObjectArray(AddOrRenewLatestShardRetentionLeaseSequenceResult::setResult,
                ShardLeaseApplyResult.PARSER, new ParseField(RESULT_FIELD));
    }


    public static AddOrRenewLatestShardRetentionLeaseSequenceResult fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
