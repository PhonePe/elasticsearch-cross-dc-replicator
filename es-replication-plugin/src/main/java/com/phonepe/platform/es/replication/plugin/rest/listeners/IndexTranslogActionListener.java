package com.phonepe.platform.es.replication.plugin.rest.listeners;

import com.phonepe.platform.es.replicator.models.StoreLargeTranslogResponse;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.rest.RestChannel;
import org.elasticsearch.rest.RestStatus;

import static com.phonepe.platform.es.replication.plugin.utils.RestUtil.sendSafeResponse;

@Slf4j
public class IndexTranslogActionListener implements ActionListener<DocWriteResponse> {
    private final RestChannel channel;

    public IndexTranslogActionListener(final RestChannel channel) {
        this.channel = channel;
    }

    @Override
    public void onResponse(DocWriteResponse docWriteResponse) {
        sendSafeResponse(channel, buildSuccessResponse((IndexResponse) docWriteResponse), RestStatus.OK);
    }

    @Override
    public void onFailure(Exception e) {
        log.error("Failed to index translog document", e);
        sendSafeResponse(channel, buildErrorResponse(e), RestStatus.OK);
    }

    private StoreLargeTranslogResponse buildSuccessResponse(IndexResponse indexResponse) {
       return StoreLargeTranslogResponse.builder()
                   .success(true)
                   .documentId(indexResponse.getId())
                   .build();
    }

    private StoreLargeTranslogResponse buildErrorResponse(Exception e) {
       return StoreLargeTranslogResponse.builder()
                    .success(false)
                    .errorMessage(e.getMessage())
                    .build();

    }
}

