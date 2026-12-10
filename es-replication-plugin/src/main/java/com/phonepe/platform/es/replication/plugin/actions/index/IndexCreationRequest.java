package com.phonepe.platform.es.replication.plugin.actions.index;

import static org.elasticsearch.action.ValidateActions.addValidationError;

import java.io.IOException;
import java.util.Map;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.IndicesRequest;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.master.AcknowledgedRequest;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;

@Getter
@EqualsAndHashCode
@SuppressWarnings("java:S110") // This class has 6 parents which is greater than 5 authorized.
public class IndexCreationRequest extends AcknowledgedRequest<IndexCreationRequest> implements IndicesRequest.Replaceable {

    private String[] indices;
    private Map<String, Object> settings;

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeStringArray(indices);
        out.writeMap(settings, StreamOutput::writeString, StreamOutput::writeGenericValue);
    }
    public IndexCreationRequest(String indexName, Map<String, Object> settings){
        super(TRAPPY_IMPLICIT_DEFAULT_MASTER_NODE_TIMEOUT, DEFAULT_ACK_TIMEOUT);
        this.indices = new String[]{indexName};
        this.settings = settings;
    }
    public IndexCreationRequest(StreamInput input) throws IOException {
        super(input);
        indices = input.readStringArray();
        settings = input.readMap(StreamInput::readString, StreamInput::readGenericValue);
    }

    @Override
    public ActionRequestValidationException validate() {
        ActionRequestValidationException validationException = null;
        if (indices == null) {
            validationException = addValidationError("indices is missing", validationException);
        }

        if (settings == null) {
            validationException = addValidationError("settings is missing", validationException);
        }
        return validationException;
    }

    @Override
    public String[] indices() {
        return indices;
    }

    @Override
    public IndicesOptions indicesOptions() {
        return IndicesOptions.strictSingleIndexNoExpandForbidClosed();
    }

    @Override
    public IndicesRequest indices(String... indices) {
        this.indices = indices;
        return this;
    }

}

