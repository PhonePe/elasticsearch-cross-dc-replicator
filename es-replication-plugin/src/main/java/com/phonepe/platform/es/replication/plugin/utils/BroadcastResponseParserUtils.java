package com.phonepe.platform.es.replication.plugin.utils;

import static org.elasticsearch.rest.action.RestActions.FAILED_FIELD;
import static org.elasticsearch.rest.action.RestActions.FAILURES_FIELD;
import static org.elasticsearch.rest.action.RestActions.SUCCESSFUL_FIELD;
import static org.elasticsearch.rest.action.RestActions.TOTAL_FIELD;
import static org.elasticsearch.rest.action.RestActions._SHARDS_FIELD;
import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;
import static org.elasticsearch.xcontent.ConstructingObjectParser.optionalConstructorArg;

import java.util.List;
import lombok.NoArgsConstructor;
import org.elasticsearch.action.support.DefaultShardOperationFailedException;
import org.elasticsearch.action.support.broadcast.BroadcastResponse;
import org.elasticsearch.xcontent.ConstructingObjectParser;

@NoArgsConstructor(access = lombok.AccessLevel.PRIVATE)
public class BroadcastResponseParserUtils {

    public static <T extends BroadcastResponse> void declareBroadcastFields(ConstructingObjectParser<T, Void> PARSER) {
        @SuppressWarnings("unchecked") ConstructingObjectParser<BroadcastResponse, Void> shardsParser = new ConstructingObjectParser<>(
                _SHARDS_FIELD.getPreferredName(),
                true,
                arg -> new BroadcastResponse((int) arg[0], (int) arg[1], (int) arg[2], (List<DefaultShardOperationFailedException>) arg[3])
        );
        shardsParser.declareInt(constructorArg(), TOTAL_FIELD);
        shardsParser.declareInt(constructorArg(), SUCCESSFUL_FIELD);
        shardsParser.declareInt(constructorArg(), FAILED_FIELD);
        shardsParser.declareObjectArray(
                optionalConstructorArg(),
                (p, c) -> DefaultShardOperationFailedException.fromXContent(p),
                FAILURES_FIELD
        );
        PARSER.declareObject(constructorArg(), shardsParser, _SHARDS_FIELD);
    }

}
