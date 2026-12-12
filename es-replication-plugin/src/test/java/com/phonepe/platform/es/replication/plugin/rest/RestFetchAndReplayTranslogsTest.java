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

package com.phonepe.platform.es.replication.plugin.rest;

import com.phonepe.platform.es.replication.plugin.ReplicationPluginESIntegTestCase;
import com.phonepe.platform.es.replicator.models.*;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.rest.RestStatus;

import java.io.IOException;

public class RestFetchAndReplayTranslogsTest extends ReplicationPluginESIntegTestCase {

    public void testFetchAndReplayTranslogs_InvalidRequest_BadRequest() throws Exception {
        String  indexName = "test_fetch_invalid_request";
        createSinkIndex(indexName);

        Request req = new Request("POST", RestFetchAndReplayTranslogs.URL);
        req.setJsonEntity("{invalid json}");

        try {
            getRestClient().performRequest(req);
            fail("Should have thrown ResponseException for bad request");
        } catch (ResponseException e) {
            assertEquals(RestStatus.BAD_REQUEST.getStatus(), e.getResponse().getStatusLine().getStatusCode());
        }
    }

    public void testFetchAndReplayTranslogs_MissingIndex_ReturnsSuccessFalse() throws Exception {
        var request = buildFetchAndReplayRequest("nonexistent_index", 0, "doc123", "http://source/callback");

        Response response = fetchAndReplayTranslogsRaw(request);
        assertEquals(RestStatus.OK.getStatus(), response.getStatusLine().getStatusCode());

        var errorResponse = MAPPER.readValue(response.getEntity().getContent(), ReplayTranslogChangesResponse.class);
        assertFalse(errorResponse.isSuccess());
        assertEquals(ErrorCode.TRANSLOG_FETCH_FAILED, errorResponse.getErrorCode());
        assertNotNull(errorResponse.getErrorMessage());
    }

    public void testFetchAndReplayTranslogs_UnreachableCallBackURL() throws Exception {
        String indexName = "test_fetch_valid_format";
        createSinkIndex(indexName);

        var request = buildFetchAndReplayRequest(indexName, 0, "doc123", "http://localhost:9200/callback");

        Response response = fetchAndReplayTranslogsRaw(request);
        assertEquals(RestStatus.OK.getStatus(), response.getStatusLine().getStatusCode());

        var errorResponse = MAPPER.readValue(response.getEntity().getContent(), ReplayTranslogChangesResponse.class);
        assertFalse(errorResponse.isSuccess());
        assertEquals(ErrorCode.TRANSLOG_FETCH_FAILED, errorResponse.getErrorCode());
        assertNotNull(errorResponse.getErrorMessage());
    }

    private void createSinkIndex(String indexName) {
        prepareCreate(indexName)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.replication.role", ClusterRole.SINK.name())
                        .build())
                .get();
        ensureGreen(indexName);
    }

    private FetchAndReplayRequest buildFetchAndReplayRequest(String indexName, int shardId,
                                                             String docId, String callbackUrl) {
        return FetchAndReplayRequest.builder()
                .indexName(indexName)
                .shardId(shardId)
                .largeTranslogDocumentId(docId)
                .callbackUrl(callbackUrl)
                .build();
    }

    private Response fetchAndReplayTranslogsRaw(FetchAndReplayRequest request) throws IOException {
        Request req = new Request("POST", RestFetchAndReplayTranslogs.URL);
        req.setJsonEntity(MAPPER.writeValueAsString(request));
        return getRestClient().performRequest(req);
    }
}

