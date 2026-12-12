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
