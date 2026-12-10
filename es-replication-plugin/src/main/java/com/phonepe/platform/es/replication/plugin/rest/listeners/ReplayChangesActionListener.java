package com.phonepe.platform.es.replication.plugin.rest.listeners;

import com.phonepe.platform.es.replication.plugin.actions.replay.ReplayChangesResponse;
import com.phonepe.platform.es.replication.plugin.exceptions.MappingUpdateRequiredException;
import com.phonepe.platform.es.replicator.models.ErrorCode;
import com.phonepe.platform.es.replicator.models.FetchAndReplayRequest;
import com.phonepe.platform.es.replicator.models.ReplayTranslogChangesResponse;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.rest.RestChannel;
import org.elasticsearch.rest.RestStatus;

import static com.phonepe.platform.es.replication.plugin.utils.RestUtil.sendSafeResponse;

@Slf4j
public class ReplayChangesActionListener implements ActionListener<ReplayChangesResponse> {
    private final FetchAndReplayRequest request;
    private final RestChannel channel;

    public ReplayChangesActionListener(final FetchAndReplayRequest request, final RestChannel channel) {
        this.request = request;
        this.channel = channel;
    }

    @Override
    public void onResponse(final ReplayChangesResponse replayResponse) {
        log.info("Successfully replayed large translogs for index: {}, shard: {}, lastSeqNo: {}, largeTranslogDocId: {}",
                request.getIndexName(), request.getShardId(), replayResponse.getLastSuccessfulSeqNo(),
                request.getLargeTranslogDocumentId());
        sendSafeResponse(channel, buildSuccessResponse(replayResponse), RestStatus.OK);
    }

    @Override
    public void onFailure(final Exception e) {
        log.error("Error replaying translogs for index: {}, shard: {}", request.getIndexName(), request.getShardId(), e);
        sendSafeResponse(channel, buildErrorResponse(e), RestStatus.OK);
    }

    private ReplayTranslogChangesResponse buildSuccessResponse(final ReplayChangesResponse replayResponse) {
        return ReplayTranslogChangesResponse.builder()
                .success(replayResponse.isSuccess())
                .sequence(replayResponse.getLastSuccessfulSeqNo())
                .errorCode(replayResponse.getErrorCode())
                .lastKnownGlobalCheckpoint(replayResponse.getGlobalCheckpoint())
                .lastKnownLocalCheckpoint(replayResponse.getLocalCheckpoint())
                .build();

    }

    private ReplayTranslogChangesResponse buildErrorResponse(final Exception ex) {
        ReplayTranslogChangesResponse.ReplayTranslogChangesResponseBuilder responseBuilder =
                ReplayTranslogChangesResponse.builder()
                        .success(false)
                        .errorMessage(ex.getLocalizedMessage());

        if (ex instanceof MappingUpdateRequiredException mappingException) {
            responseBuilder.errorCode(ErrorCode.MAPPING_UPDATE_REQUIRED);
            responseBuilder.errorMessage(mappingException.getDetailedMessage());
        }

        return responseBuilder.build();

    }
}

