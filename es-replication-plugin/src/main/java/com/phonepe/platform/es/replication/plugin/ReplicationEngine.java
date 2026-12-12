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

package com.phonepe.platform.es.replication.plugin;

import static com.phonepe.platform.es.replication.plugin.ReplicatorPluginSettings.INDEX_REPLICATION_ROLE;

import com.phonepe.platform.es.replicator.models.ClusterRole;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicReference;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.index.engine.EngineConfig;
import org.elasticsearch.index.engine.InternalEngine;
import org.elasticsearch.index.seqno.SequenceNumbers;

@Slf4j
public class ReplicationEngine extends InternalEngine {

    private final AtomicReference<ClusterRole> clusterRole;

    public ReplicationEngine(final EngineConfig engineConfig) {
        super(engineConfig);
        final ClusterRole role = getRoleFromIndexSetting(engineConfig);
        this.clusterRole = new AtomicReference<>(role);
        log.info("Initialized dynamic replication engine with role: {}", role);
        engineConfig.getIndexSettings()
                .getScopedSettings()
                .addSettingsUpdateConsumer(INDEX_REPLICATION_ROLE, this::updateClusterRole);
    }

    @Override
    protected boolean assertNonPrimaryOrigin(final Operation operation) {
        return !isSourceRole() || super.assertNonPrimaryOrigin(operation);
    }

    @Override
    protected boolean assertPrimaryIncomingSequenceNumber(final Operation.Origin origin,
                                                          final long seqNo) {
        return isSourceRole()
               ? super.assertPrimaryIncomingSequenceNumber(origin, seqNo)
               : assertValidReplicatedOperation(origin, seqNo);
    }

    private boolean assertValidReplicatedOperation(final Operation.Origin origin,
                                                   final long seqNo) {
        assert origin == Operation.Origin.PRIMARY : "Expected origin PRIMARY for replicated ops but was " + origin;
        assert seqNo
                != SequenceNumbers.UNASSIGNED_SEQ_NO : "Expected valid sequence number for replicated op but was unassigned";
        return true;
    }

    @Override
    public int fillSeqNoGaps(long primaryTerm) throws IOException {
        return isSourceRole()
               ? super.fillSeqNoGaps(primaryTerm)
               : 0;
    }

    @Override
    protected long generateSeqNoForOperationOnPrimary(final Operation operation) {
        return isSourceRole()
               ? super.generateSeqNoForOperationOnPrimary(operation)
               : useExistingSeqNo(operation);
    }

    private long useExistingSeqNo(final Operation operation) {
        assert operation.origin() == Operation.Origin.PRIMARY;
        if (operation.seqNo() == SequenceNumbers.UNASSIGNED_SEQ_NO) {
            throw new IllegalStateException("Expected valid sequence number for replicated op but was unassigned");
        }
        return operation.seqNo();
    }

    @Override
    protected IndexingStrategy indexingStrategyForOperation(final Index index) throws IOException {
        return isSourceRole()
               ? super.indexingStrategyForOperation(index)
               : planIndexingAsNonPrimary(index);
    }

    @Override
    protected DeletionStrategy deletionStrategyForOperation(final Delete delete) throws IOException {
        return isSourceRole()
               ? super.deletionStrategyForOperation(delete)
               : planDeletionAsNonPrimary(delete);
    }

    private void updateClusterRole(final String clusterRoleSetting) {
        this.clusterRole.set(ClusterRole.valueOf(clusterRoleSetting));
        log.info("cluster role updated to {}", clusterRoleSetting);
    }

    private static ClusterRole getRoleFromIndexSetting(EngineConfig engineConfig) {
        return ClusterRole.valueOf(INDEX_REPLICATION_ROLE.get(engineConfig.getIndexSettings()
                .getSettings()));
    }

    private boolean isSourceRole() {
        return clusterRole.get() == ClusterRole.SOURCE;
    }

}
