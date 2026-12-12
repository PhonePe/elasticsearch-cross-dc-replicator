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

package com.phonepe.platform.es.connector.source.managers;

import com.phonepe.plaftorm.es.replicator.commons.queue.WriteResult;
import com.phonepe.platform.es.connector.source.store.ZKCheckpoints;
import com.phonepe.platform.es.replicator.models.ClusterRole;
import com.phonepe.platform.es.replicator.models.GetTranslogChangesRequest;
import com.phonepe.platform.es.replicator.models.RetainAndResetCheckpointsResult;
import com.phonepe.platform.es.replicator.models.UpdateSettingsResponse;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;
import com.phonepe.platform.es.replicator.models.checkpoint.AllIndicesCheckpoints;
import com.phonepe.platform.es.replicator.models.checkpoint.IndexReplicationCheckpointsResetRequest;
import com.phonepe.platform.es.replicator.models.checkpoint.IndexReplicationCheckpointsResetResponse;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewLatestShardRetentionLeaseSequenceResult;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewRetentionLeaseRequest;
import com.phonepe.platform.es.replicator.models.replication.ReplicationAction;
import com.phonepe.platform.es.replicator.models.replication.ReplicationCommand;
import com.phonepe.platform.es.replicator.models.replication.ReplicationCommandExecutionStatus;
import io.appform.signals.signals.ConsumingSyncSignal;
import java.io.IOException;
import java.util.List;
import java.util.Optional;

public interface SourceReplicationManager {
    ReplicationCommandExecutionStatus startReplication();

    ReplicationCommandExecutionStatus stopReplication();

    Optional<ZKCheckpoints> getAllZKCheckpoints();

    List<IndexReplicationCheckpointsResetResponse> resetIndexReplicationCheckpoints(
        List<IndexReplicationCheckpointsResetRequest> requests);

    AllIndicesCheckpoints getAllIndicesCheckpointsInfo() throws IOException;

    ConsumingSyncSignal<ReplicationCommand> getOnConnectorStateChange();

    TranslogChanges getTranslogChanges(GetTranslogChangesRequest changesRequest);

    WriteResult replayTranslogChanges(GetTranslogChangesRequest changesRequest);

    ReplicationAction getReplicationStatus();

    UpdateSettingsResponse addClusterTypeToSettings(String indexNamePattern, ClusterRole clusterRole) throws IOException;

    void addOrRenewRetentionLease(AddOrRenewRetentionLeaseRequest leaseRequest) throws IOException;

    AddOrRenewLatestShardRetentionLeaseSequenceResult retainLatestCheckpoints(
            String clusterId,
            String... indices) throws IOException;

    RetainAndResetCheckpointsResult retainAndResetReplicationCheckpoints(
            String... indices) throws IOException;
}
