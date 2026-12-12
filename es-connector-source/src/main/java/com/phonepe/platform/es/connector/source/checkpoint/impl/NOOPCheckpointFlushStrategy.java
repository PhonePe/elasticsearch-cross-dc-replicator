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

package com.phonepe.platform.es.connector.source.checkpoint.impl;

import com.phonepe.platform.es.connector.source.checkpoint.CheckpointFlushStrategy;
import com.phonepe.platform.es.connector.source.store.ShardReplicationCheckpoint;

public class NOOPCheckpointFlushStrategy implements CheckpointFlushStrategy {
    @Override
    public boolean flush(final ShardReplicationCheckpoint replicationCheckpoint) {
        // nothing to be done here
        return true;
    }

    @Override
    public boolean forceFlush(final ShardReplicationCheckpoint replicationCheckpoint) {
        return true;
    }
}
