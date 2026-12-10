package com.phonepe.platform.es.replication.plugin.actions.metadata.checkpoint;

import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.broadcast.BroadcastRequest;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;

import java.io.IOException;

@Data
@NoArgsConstructor
public class FetchCheckpointsRequest extends BroadcastRequest<FetchCheckpointsRequest> {

    public FetchCheckpointsRequest(StreamInput in) throws IOException {
        super(in);
    }

    @Builder
    public FetchCheckpointsRequest(String[] indices, IndicesOptions indicesOptions, @Nullable TimeValue timeout) {
        super(indices, indicesOptions, timeout);
    }

    @Override
    public ActionRequestValidationException validate() {
        return null;
    }
}
