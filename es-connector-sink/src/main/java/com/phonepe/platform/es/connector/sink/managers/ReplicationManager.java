package com.phonepe.platform.es.connector.sink.managers;

import com.phonepe.platform.es.replicator.models.ClusterRole;
import com.phonepe.platform.es.replicator.models.EsGetTranslogChangesResponse;
import com.phonepe.platform.es.replicator.models.UpdateSettingsResponse;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;
import com.phonepe.platform.es.replicator.models.checkpoint.AllIndicesCheckpoints;

import com.phonepe.platform.es.replicator.models.checkpoint.IndexReplicationCheckpointsResetRequest;
import com.phonepe.platform.es.replicator.models.replication.ReplicationAction;
import com.phonepe.platform.es.replicator.models.replication.ReplicationCommandExecutionStatus;

import java.io.IOException;
import java.util.List;

public interface ReplicationManager {
    ReplicationCommandExecutionStatus startReplication();

    ReplicationCommandExecutionStatus stopReplication();

    AllIndicesCheckpoints getAllIndicesCheckpointsInfo() throws IOException;

    List<IndexReplicationCheckpointsResetRequest> getAllIndicesSyncedCheckpointInfo()
            throws IOException;

    void replayTranslogChanges(TranslogChanges translogChanges) throws IOException;

    ReplicationAction getReplicationStatus();

    UpdateSettingsResponse addClusterTypeToSettings(String indexNamePattern, ClusterRole clusterRole) throws IOException;

    EsGetTranslogChangesResponse getLargeTranslogFromDocument(final String documentId, final String requestToken) throws IOException;
}
