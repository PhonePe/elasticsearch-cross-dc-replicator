package com.phonepe.plaftorm.es.replicator.commons.cluster;

import com.phonepe.plaftorm.es.replicator.commons.lifecycle.ManagedLifecycle;
import com.phonepe.platform.es.replicator.models.replication.ReplicationAction;
import com.phonepe.platform.es.replicator.models.replication.ReplicationCommand;
import com.phonepe.platform.es.replicator.models.replication.ReplicationCommandExecutionStatus;

import java.util.function.Consumer;

public interface ReplicationClusterController extends ManagedLifecycle {
    ReplicationCommandExecutionStatus execute(ReplicationCommand metaData);
    void registerCommandHandler(Consumer<ReplicationCommand> stateChangeListener);
    ReplicationAction getReplicationStatus();
}
