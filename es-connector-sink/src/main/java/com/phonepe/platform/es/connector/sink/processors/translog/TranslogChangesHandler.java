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

package com.phonepe.platform.es.connector.sink.processors.translog;

import com.phonepe.platform.es.client.ESClient;
import com.phonepe.platform.es.connector.sink.config.TranslogChangesStreamProcessorConfig;
import com.phonepe.platform.es.connector.sink.metrics.SinkMetricsHandler;
import com.phonepe.platform.es.connector.sink.security.TokenEncryptionManager;
import com.phonepe.platform.es.connector.sink.utils.SinkUtils;
import com.phonepe.platform.es.replicator.models.ErrorCode;
import com.phonepe.platform.es.replicator.models.FetchAndReplayRequest;
import com.phonepe.platform.es.replicator.models.ReplayTranslogChangesRequest;
import com.phonepe.platform.es.replicator.models.ReplayTranslogChangesResponse;
import com.phonepe.platform.es.replicator.models.TranslogSequenceRange;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;
import com.phonepe.platform.es.replicator.models.changes.LargeTranslogMetadata;
import lombok.extern.slf4j.Slf4j;

import jakarta.inject.Inject;
import jakarta.inject.Named;
import jakarta.inject.Singleton;
import java.io.IOException;

@Slf4j
@Singleton
public class TranslogChangesHandler {

    private final ESClient followerEsClient;
    private final SinkMetricsHandler sinkMetricsHandler;
    private final TranslogChangesStreamProcessorConfig.TranslogChangesReplayConfig changesReplayConfig;
    private final TokenEncryptionManager tokenEncryptionManager;
    private final String callbackUrl;

    @Inject
    public TranslogChangesHandler(final ESClient followerEsClient,
                                  final SinkMetricsHandler sinkMetricsHandler,
                                  final TranslogChangesStreamProcessorConfig.TranslogChangesReplayConfig changesReplayConfig,
                                  final TokenEncryptionManager tokenEncryptionManager,
                                  @Named("serverUrl") final String serverUrl) {
        this.followerEsClient = followerEsClient;
        this.sinkMetricsHandler = sinkMetricsHandler;
        this.changesReplayConfig = changesReplayConfig;
        this.tokenEncryptionManager = tokenEncryptionManager;
        this.callbackUrl = serverUrl + SinkUtils.REPLICATION_SINK_LARGE_TRANSLOG_ENDPOINT;

        log.info("TranslogChangesHandler initialized with callback URL: {}", callbackUrl);
    }

    public TranslogChangeProcessResult process(TranslogChanges changes) throws IOException {
        if (changes.getLargeTranslogMetadata() != null) {
            final LargeTranslogMetadata metadata = changes.getLargeTranslogMetadata();
            if (metadata.getLargeTranslogDocumentId() != null && !metadata.getLargeTranslogDocumentId().isEmpty()) {
                log.debug("large translog fetch request detected for index: {}, shard: {}, largeTranslogDocId: {}, calling plugin fetch-and-replay endpoint",
                        changes.getIndexName(), changes.getShardId(), metadata.getLargeTranslogDocumentId());
                return fetchAndReplayShardChanges(changes);
            } else {
                log.warn("Received empty largeTranslogDocumentId for index: {}, shard: {}.", changes.getIndexName(), changes.getShardId());
                return buildErrorResult(changes, new Exception("Empty largeTranslogDocumentId received, cannot fetch and replay large translogs."));
            }
        } else {
            ReplayTranslogChangesRequest replayTranslogChangesRequest = ReplayTranslogChangesRequest.builder()
                    .shardId(changes.getShardId())
                    .indexName(changes.getIndexName())
                    .translogs(changes.getTranslogs())
                    .maxSeqNoOfUpdatesOrDeletes(changes.getMaxSeqNoOfUpdatesOrDeletes())
                    .refreshPolicy(changesReplayConfig.getRefreshPolicy())
                    .build();

            log.debug("Sending replay request for {} changes for index: {}, shard: {}",
                    changes.getTranslogs().size(), changes.getIndexName(), changes.getShardId());
            ReplayTranslogChangesResponse resp = followerEsClient.replayShardChanges(replayTranslogChangesRequest);
            sinkMetricsHandler.recordSinkTranslogMetrics(replayTranslogChangesRequest, resp);
            return buildTranslogChangeProcessResult(resp);
        }
    }

    private TranslogChangeProcessResult buildTranslogChangeProcessResult(ReplayTranslogChangesResponse response) {
        return TranslogChangeProcessResult.builder()
                .success(response.isSuccess())
                .errorCode(response.getErrorCode())
                .errorMessage(response.getErrorMessage())
                .lastSuccessfulSequence(response.getSequence())
                .build();
    }

    private TranslogChangeProcessResult fetchAndReplayShardChanges(final TranslogChanges changes) throws IOException {
        final LargeTranslogMetadata metadata = changes.getLargeTranslogMetadata();
        final String largeTranslogDocId = metadata.getLargeTranslogDocumentId();
        final TranslogSequenceRange sequenceRange = TranslogSequenceRange.fromDocumentId(largeTranslogDocId);
        long toSeqNo = sequenceRange.getToSeqNo();
        log.info("Calling plugin fetch-and-replay for index: {}, shard: {}, toSeqNo: {}, largeTranslogDocId: {}, callbackUrl: {}",
                changes.getIndexName(), changes.getShardId(), toSeqNo, largeTranslogDocId, callbackUrl);
        final long startTime = System.currentTimeMillis();

        final FetchAndReplayRequest request = FetchAndReplayRequest.builder()
                .shardId(changes.getShardId())
                .indexName(changes.getIndexName())
                .refreshPolicy(changesReplayConfig.getRefreshPolicy())
                .largeTranslogDocumentId(largeTranslogDocId)
                .callbackUrl(callbackUrl + "/" + largeTranslogDocId)
                .toSeqNo(toSeqNo)
                .build();

        final String encryptedToken = tokenEncryptionManager.encrypt(largeTranslogDocId);
        log.debug("Generated encrypted token for largeTranslogDocId: {} for index: {}, shard: {}",
                largeTranslogDocId, changes.getIndexName(), changes.getShardId());

        final ReplayTranslogChangesResponse response = followerEsClient.fetchAndReplayTranslogs(request, encryptedToken);

        if (response == null) {
            log.error("Fetch-and-replay failed for index: {}, shard: {}, largeTranslogDocId: {}, errorCode: {}, errorMessage: {}",
                    changes.getIndexName(), changes.getShardId(), largeTranslogDocId,
                    "null", "null response");
            return buildErrorResult(changes, new Exception("Null response from fetch-and-replay"));
        } else if (response.isSuccess()) {
            log.info("Fetch-and-replay success for largeTranslogDocId={} (took {} ms)", largeTranslogDocId, System.currentTimeMillis() - startTime);
            sinkMetricsHandler.recordSinkTranslogMetrics(changes.getIndexName(), changes.getShardId(),
                    metadata.getTranslogSizeInBytes(), response, toSeqNo - sequenceRange.getFromSeqNo() + 1);
            return buildTranslogChangeProcessResult(response);
        } else {
            log.error("Fetch-and-replay failed: largeTranslogDocId={}, errorCode={}, errorMsg={}",
                    largeTranslogDocId, response.getErrorCode(), response.getErrorMessage());
            return buildTranslogChangeProcessResult(response);
        }
    }

    private TranslogChangeProcessResult buildErrorResult(TranslogChanges changes, Exception e) {
        String largeTranslogDocId = changes.getLargeTranslogMetadata() != null
                ? changes.getLargeTranslogMetadata().getLargeTranslogDocumentId()
                : null;
        log.error("Failed to fetch and replay large translogs for index: {}, shard: {}, largeTranslogDocId: {}. Will be retried by Failsafe.",
                changes.getIndexName(), changes.getShardId(), largeTranslogDocId, e);

        return TranslogChangeProcessResult.builder()
                .success(false)
                .errorCode(ErrorCode.TRANSLOG_FETCH_FAILED)
                .errorMessage("Failed to fetch and replay large translogs: " + e.getMessage())
                .lastSuccessfulSequence(-1L)
                .build();
    }
}
