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

