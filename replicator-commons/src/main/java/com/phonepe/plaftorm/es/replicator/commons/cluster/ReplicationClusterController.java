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
