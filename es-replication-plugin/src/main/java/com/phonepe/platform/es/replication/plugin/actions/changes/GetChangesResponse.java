package com.phonepe.platform.es.replication.plugin.actions.changes;

import lombok.Data;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.index.translog.Translog;

import java.io.IOException;
import java.util.List;

@Data
public class GetChangesResponse extends ActionResponse {
    private final List<Translog.Operation> changes;
    private final long fromSeqNo;
    private final long  maxSeqNoOfUpdatesOrDeletes;
    private final long lastSyncedGlobalCheckpoint;
    private final List<String> documentIds; // useful for debugging

    public GetChangesResponse(StreamInput inp) throws IOException {
        this.changes = inp.readCollectionAsList(Translog.Operation::readOperation);
        this.fromSeqNo = inp.readLong();
        this.maxSeqNoOfUpdatesOrDeletes = inp.readLong();
        this.lastSyncedGlobalCheckpoint = inp.readLong();
        this.documentIds = inp.readStringCollectionAsList();
    }

    public GetChangesResponse(List<Translog.Operation> operations,
                              long fromSeqNo,
                              long maxSeqNoOfUpdatesOrDeletes,
                              long lastSyncedGlobalCheckpoint,
                              List<String> documentIds) {
        this.changes = operations;
        this.fromSeqNo = fromSeqNo;
        this.maxSeqNoOfUpdatesOrDeletes = maxSeqNoOfUpdatesOrDeletes;
        this.lastSyncedGlobalCheckpoint = lastSyncedGlobalCheckpoint;
        this.documentIds = documentIds;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeCollection(changes, (outStream, change) -> change.writeTo(outStream));
        out.writeLong(fromSeqNo);
        out.writeLong(maxSeqNoOfUpdatesOrDeletes);
        out.writeLong(lastSyncedGlobalCheckpoint);
        out.writeStringCollection(documentIds);
    }
}
