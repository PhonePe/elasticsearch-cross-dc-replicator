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

