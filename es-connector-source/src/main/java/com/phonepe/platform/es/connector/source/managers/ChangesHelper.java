package com.phonepe.platform.es.connector.source.managers;

import com.phonepe.plaftorm.es.replicator.commons.queue.MessageQueue;
import com.phonepe.plaftorm.es.replicator.commons.queue.WriteResult;
import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.source.exceptions.TranslogChangesWriteFailException;
import com.phonepe.platform.es.replicator.models.EsGetTranslogChangesResponse;
import com.phonepe.platform.es.replicator.models.GetTranslogChangesRequest;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

@Singleton
public class ChangesHelper {
    private final ESClient esClient;

    private final MessageQueue<TranslogChanges> messageQueue;

    @Inject
    public ChangesHelper(ESClient esClient, MessageQueue<TranslogChanges> messageQueue) {
        this.esClient = esClient;
        this.messageQueue = messageQueue;
    }


    public WriteResult replayChanges(GetTranslogChangesRequest changesRequest) {
        try {
            EsGetTranslogChangesResponse response = esClient.getShardTranslogs(changesRequest);

            TranslogChanges changes = TranslogChanges.builder()
                    .indexName(changesRequest.getIndexName())
                    .shardId(changesRequest.getShardId())
                    .connectorSentTimestamp(System.currentTimeMillis())
                    .translogs(response.getChanges())
                    .maxSeqNoOfUpdatesOrDeletes(response.getMaxSeqNoOfUpdatesOrDeletes())
                    .build();

            return messageQueue.write(changes, changes.getIndexName() + changesRequest.getShardId());
        } catch (Exception e) {
            throw new TranslogChangesWriteFailException("Failed to replay translog changes", e);
        }
    }
}
