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
