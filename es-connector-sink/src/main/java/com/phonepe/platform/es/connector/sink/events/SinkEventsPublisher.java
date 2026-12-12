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

package com.phonepe.platform.es.connector.sink.events;


import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.phonepe.platform.es.connector.sink.processors.translog.TranslogChangeProcessResult;
import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.events.models.AliasChangeEvent;
import com.phonepe.platform.es.replicator.models.events.models.CreateIndexEvent;
import com.phonepe.platform.es.replicator.models.events.models.EventType;
import com.phonepe.platform.es.replicator.models.events.models.InvalidTokenDetectedEvent;
import com.phonepe.platform.es.replicator.models.events.models.MappingChangeEvent;
import com.phonepe.platform.es.replicator.models.events.models.MappingCreateEvent;
import com.phonepe.platform.es.replicator.models.events.models.MessageApplyExceptionEvent;
import com.phonepe.platform.es.replicator.models.events.models.ReplicationLagMonitorTaskEvent;
import com.phonepe.platform.es.replicator.models.events.models.ReplicationLagReportEvent;
import com.phonepe.platform.es.replicator.models.events.models.ReplicatorEvent;
import com.phonepe.platform.es.replicator.models.events.models.SettingChangeEvent;
import com.phonepe.platform.es.replicator.models.events.models.TranslogReplayRetryAttemptedEvent;
import com.phonepe.platform.es.replicator.models.metadata.impl.IndexMetadata;
import io.appform.signals.signalhandlers.SignalConsumer;
import io.appform.signals.signals.ConsumingFireForgetSignal;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Singleton
public class SinkEventsPublisher {

    private final ConsumingFireForgetSignal<ReplicatorEvent<?>> signal;
    private final ReplicatorClusterInfo replicatorClusterInfo;

    public void registerEventsListener(SignalConsumer<ReplicatorEvent<?>> consumer) {
        this.signal.connect(consumer);
    }

    @Inject
    public SinkEventsPublisher(ReplicatorClusterInfo replicatorClusterInfo){
        signal = new ConsumingFireForgetSignal<>();
        this.replicatorClusterInfo = replicatorClusterInfo;
    }

    public void fireIndexCreationSuccessEvent(EsIndexMetadata data){
        if(data != null) {
            CreateIndexEvent createIndexEvent = CreateIndexEvent.builder()
                    .indexName(data.getIndexName())
                    .eventType(EventType.CREATE_INDEX_SUCCESS)
                    .indexMetadata(data)
                    .build();
            dispatch(createIndexEvent, EventType.CREATE_INDEX_SUCCESS);
        }
    }

    public void fireIndexCreationFailureEvent(EsIndexMetadata data, String reason){
        if(data != null) {
            CreateIndexEvent createIndexEvent = CreateIndexEvent.builder()
                    .indexName(data.getIndexName())
                    .eventType(EventType.CREATE_INDEX_FAILURE)
                    .errorMessage(reason)
                    .build();
            dispatch(createIndexEvent, EventType.CREATE_INDEX_FAILURE);
        }
    }

    public void triggerMappingUpdatedEvent(IndexMetadata indexMetadata, Exception e){
        MappingChangeEvent mappingChangeEvent = MappingChangeEvent.builder()
                .indexName(indexMetadata.getEsIndexMetadata().getIndexName())
                .clusterName(replicatorClusterInfo.getName())
                .oldMappingVersion(indexMetadata.getEsIndexMetadata().getMappingVersion())
                .errorMessage(e.getMessage())
                .build();
        dispatch(mappingChangeEvent, EventType.MAPPING_UPDATE_SUCCESS);
    }

    public void fireMappingCreationSuccessEvent(EsIndexMetadata esIndexMetadata){
        MappingCreateEvent mappingCreateEvent = MappingCreateEvent.builder()
                .clusterName(replicatorClusterInfo.getName())
                .indexName(esIndexMetadata.getIndexName())
                .build();
        dispatch(mappingCreateEvent, EventType.MAPPING_CREATE_SUCCESS);
    }

    public void fireMappingCreationFailureEvent(EsIndexMetadata esIndexMetadata, String reason){
        MappingCreateEvent mappingCreateEvent = MappingCreateEvent.builder()
                .clusterName(replicatorClusterInfo.getName())
                .indexName(esIndexMetadata.getIndexName())
                .errorMessage(reason)
                .build();
        dispatch(mappingCreateEvent, EventType.MAPPING_CREATE_FAILURE);
    }

    public void fireAliasChangeSuccessEvent(EsIndexMetadata esIndexMetadata){
        AliasChangeEvent aliasChangeEvent = AliasChangeEvent.builder()
                .clusterName(replicatorClusterInfo.getName())
                .indexName(esIndexMetadata.getIndexName())
                .build();
        dispatch(aliasChangeEvent, EventType.ALIAS_UPDATE_SUCCESS);
    }

    public void fireInvalidReplicationTokenDetectedEvent(String translogDocumentId, String errorMessage){
        InvalidTokenDetectedEvent invalidTokenEvent = InvalidTokenDetectedEvent.builder()
                .clusterName(replicatorClusterInfo.getName())
                .translogDocumentId(translogDocumentId)
                .errorMessage(errorMessage)
                .build();
        dispatch(invalidTokenEvent, EventType.INVALID_REPLICATION_TOKEN_DETECTED);
    }

    public void fireAliasChangeFailureEvent(EsIndexMetadata esIndexMetadata, Exception e){
        AliasChangeEvent aliasChangeEvent = AliasChangeEvent.builder()
                .clusterName(replicatorClusterInfo.getName())
                .indexName(esIndexMetadata.getIndexName())
                .errorMessage(e.getMessage())
                .build();
        dispatch(aliasChangeEvent, EventType.ALIAS_UPDATE_FAILURE);
    }

    public void fireSettingsUpdateSuccessEvent(final EsIndexMetadata sinkIndexMetaData, final Map<String, Object> delta){
        SettingChangeEvent settingChangeEvent = SettingChangeEvent.builder()
                .indexName(sinkIndexMetaData.getIndexName())
                .clusterName(replicatorClusterInfo.getName())
                .delta(delta)
                .build();
        dispatch(settingChangeEvent, EventType.SETTINGS_CHANGE_SUCCESS);
    }

    public void fireSettingsUpdateFailureEvent(final EsIndexMetadata sinkIndexMetaData, Exception e){
        SettingChangeEvent settingChangeEvent = SettingChangeEvent.builder()
                .indexName(sinkIndexMetaData.getIndexName())
                .clusterName(replicatorClusterInfo.getName())
                .errorMessage(e.getMessage())
                .build();
        dispatch(settingChangeEvent, EventType.SETTINGS_CHANGE_FAILURE);
    }

    public void fireTranslogReplayRetryAttempted(TranslogChangeProcessResult result){
        TranslogReplayRetryAttemptedEvent settingChangeEvent = TranslogReplayRetryAttemptedEvent.builder()
                .errorMessage(result.getErrorMessage())
                .errorCode(result.getErrorCode())
                .lastSuccessfulSequence(result.getLastSuccessfulSequence())
                .build();
        dispatch(settingChangeEvent, EventType.TRANSLOG_REPLAY_RETRY_ATTEMPTED);
    }

    public <T> void fireExceptionEvent(T data,
                                       Exception e) {
        MessageApplyExceptionEvent<T> messageApplyExceptionEvent = MessageApplyExceptionEvent.<T>builder()
                .data(data)
                .errorMessage(e.getMessage())
                .build();

        dispatch(messageApplyExceptionEvent, EventType.MESSAGE_APPLY_EXCEPTION);
    }


    public void fireReplicationLagReportEvent(final ReplicationLagReportEvent event) {
        dispatch(event, EventType.REPLICATION_LAG_DETECTED);
    }


    public void fireReplicationLagMonitorStartedEvent() {
        dispatchLagMonitorLifecycleEvent(EventType.REPLICATION_LAG_MONITOR_STARTED, null);
    }

    public void fireReplicationLagMonitorStoppedEvent() {
        dispatchLagMonitorLifecycleEvent(EventType.REPLICATION_LAG_MONITOR_STOPPED, null);
    }

    public void fireReplicationLagMonitorFailedEvent(final String errorMessage) {
        dispatchLagMonitorLifecycleEvent(EventType.REPLICATION_LAG_MONITOR_FAILED, errorMessage);
    }

    private void dispatchLagMonitorLifecycleEvent(final EventType eventType, final String errorMessage) {
        ReplicationLagMonitorTaskEvent event = ReplicationLagMonitorTaskEvent.builder()
                .eventType(eventType)
                .clusterName(replicatorClusterInfo.getName())
                .nodeID(replicatorClusterInfo.getInstanceId())
                .errorMessage(errorMessage)
                .build();
        dispatch(event, eventType);
    }


    private void dispatch(Object event,
                          EventType eventType) {
        signal.dispatch(ReplicatorEvent.builder()
                .eventType(eventType)
                .data(event)
                .clusterInfo(replicatorClusterInfo)
                .generatedAtTimestamp(System.currentTimeMillis())
                .build());
    }


}
