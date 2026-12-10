package com.phonepe.platform.es.replication.plugin.actions.index;

import static org.elasticsearch.action.ValidateActions.addValidationError;

import java.io.IOException;
import java.util.Map;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.IndicesRequest;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.master.AcknowledgedRequest;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@SuppressWarnings("java:S110") // Inheritance depth > 5 is caused by the mandatory ES hierarchy
public class IndexCreationRequest extends AcknowledgedRequest<IndexCreationRequest> implements IndicesRequest.Replaceable {

    private String[] indices;
    private Map<String, Object> settings;

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeStringArray(indices);
        out.writeMap(settings, StreamOutput::writeString, StreamOutput::writeGenericValue);
    }
    public IndexCreationRequest(String indexName, Map<String, Object> settings){
        this.indices = new String[]{indexName};
        this.settings = settings;
    }
    public IndexCreationRequest(StreamInput input) throws IOException {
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
