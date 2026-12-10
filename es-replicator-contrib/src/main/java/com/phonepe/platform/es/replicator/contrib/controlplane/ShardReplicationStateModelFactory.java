package com.phonepe.platform.es.replicator.contrib.controlplane;

import lombok.extern.slf4j.Slf4j;
import org.apache.helix.participant.statemachine.StateModelFactory;

@Slf4j
public class ShardReplicationStateModelFactory extends StateModelFactory<ShardReplicationStateModel> {

    private final String workerId;

    public ShardReplicationStateModelFactory(final String workerId) {
        this.workerId = workerId;
    }

    @Override
    public ShardReplicationStateModel createNewStateModel(final String resourceName,
                                                          final String partitionName) {
        log.debug("Creating state model for resource '{}' partition '{}'", resourceName, partitionName);
        return new ShardReplicationStateModel(workerId);
    }
}

