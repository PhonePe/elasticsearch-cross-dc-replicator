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
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewLeaseResponse;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewRetentionLeaseRequest;
import lombok.val;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.Index;
import org.elasticsearch.xcontent.XContent;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;

public class RestAddRetentionLeaseTest extends ReplicationPluginESIntegTestCase {


    public void testAddRetentionLease() throws Exception {
        val indexName = "add_retention_lease";
        prepareCreate(indexName)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 1)
                        .build())
                .get();
        val index = resolveIndex(indexName);
        ensureGreen();

        index(indexName, "_doc", "1", "{}");
        index(indexName, "_doc", "2", "{}");
        index(indexName, "_doc", "3", "{}");
        index(indexName, "_doc", "4", "{}");
        refresh(indexName);
        assertEquals(4, getDocCount(indexName));

        val clusterId = testClusterId();
        final var resp = addRetentionLease(clusterId, index, 1);
        assertTrue(resp.isSuccess());
        assertEquals(AddOrRenewLeaseResponse.Result.ADDED, resp.getResult());

        index(indexName, "_doc", "3", "{}");
        index(indexName, "_doc", "4", "{}");
        index(indexName, "_doc", "5", "{}");
        refresh(indexName);
        assertEquals(5, getDocCount(indexName));


        final var resp1 = addRetentionLease(clusterId, index, 3);
        assertTrue(resp1.isSuccess());
        assertEquals(AddOrRenewLeaseResponse.Result.RENEWED, resp1.getResult());


        final var resp2 = addRetentionLease(clusterId, index, -1);
        assertFalse(resp2.isSuccess());
        assertEquals(AddOrRenewLeaseResponse.Result.INVALID_RETAINING_SEQNO, resp2.getResult());

        waitNoPendingTasksOnAll();


    }

    public void testAddRetentionLeaseWithNullClusterId() throws Exception {
        val indexName = "add_retention_lease_null_cluster";
        prepareCreate(indexName)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 1)
                        .build())
                .get();
        val index = resolveIndex(indexName);
        ensureGreen();

        val body = AddOrRenewRetentionLeaseRequest.builder()
                .clusterId(null)
                .indexName(index.getName())
                .indexUUID(index.getUUID())
                .shardId(0)
                .retainingSequenceNumber(1)
                .build();
        Request req = new Request("POST", RestAddRetentionLease.URL);
        req.setJsonEntity(MAPPER.writeValueAsString(body));

        try {
            getRestClient().performRequest(req);
            fail("Expected ResponseException for null clusterId");
        } catch (ResponseException re) {
            assertEquals(400, re.getResponse().getStatusLine().getStatusCode());
        }
    }

    public void testAddRetentionLeaseWithInvalidIndex() throws Exception {
        val clusterId = testClusterId();
        val body = AddOrRenewRetentionLeaseRequest.builder()
                .clusterId(clusterId)
                .indexName("non_existent_index")
                .indexUUID("invalid_uuid")
                .shardId(0)
                .retainingSequenceNumber(1)
                .build();
        Request req = new Request("POST", RestAddRetentionLease.URL);
        req.setJsonEntity(MAPPER.writeValueAsString(body));

        Response response = null;
        try {
            response = getRestClient().performRequest(req);
        } catch (ResponseException re) {
            response = re.getResponse();
        }
        XContent xContent = XContentFactory.xContent(XContentType.JSON);
        XContentParser parser = createParser(xContent, response.getEntity().getContent());
        AddOrRenewLeaseResponse resp = AddOrRenewLeaseResponse.fromXContent(parser);

        assertFalse(resp.isSuccess());
        assertEquals(AddOrRenewLeaseResponse.Result.UNKNOWN, resp.getResult());
    }

    public void testAddRetentionLeaseWithInvalidShardId() throws Exception {
        val indexName = "add_retention_lease_invalid_shard";
        prepareCreate(indexName)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 1)
                        .build())
                .get();
        val index = resolveIndex(indexName);
        ensureGreen();

        val clusterId = testClusterId();
        val body = AddOrRenewRetentionLeaseRequest.builder()
                .clusterId(clusterId)
                .indexName(index.getName())
                .indexUUID(index.getUUID())
                .shardId(99)
                .retainingSequenceNumber(1)
                .build();
        Request req = new Request("POST", RestAddRetentionLease.URL);
        req.setJsonEntity(MAPPER.writeValueAsString(body));

        Response response = null;
        try {
            response = getRestClient().performRequest(req);
        } catch (ResponseException re) {
            response = re.getResponse();
        }
        XContent xContent = XContentFactory.xContent(XContentType.JSON);
        XContentParser parser = createParser(xContent, response.getEntity().getContent());
        AddOrRenewLeaseResponse resp = AddOrRenewLeaseResponse.fromXContent(parser);

        assertFalse(resp.isSuccess());
        assertEquals(AddOrRenewLeaseResponse.Result.UNKNOWN, resp.getResult());
    }

    private AddOrRenewLeaseResponse addRetentionLease(String clusterId, Index index, long retainingSequenceNumber) throws IOException {
        val body = AddOrRenewRetentionLeaseRequest.builder()
                .clusterId(clusterId)
                .indexName(index.getName())
                .indexUUID(index.getUUID())
                .shardId(0)
                .retainingSequenceNumber(retainingSequenceNumber)
                .build();
        Request req = new Request("POST", RestAddRetentionLease.URL);
        req.setJsonEntity(MAPPER.writeValueAsString(body));
        Response response = null;
        try {
             response= getRestClient()
                    .performRequest(req);
        }
        catch (ResponseException re) {
            response = re.getResponse();
        }
        XContent xContent = XContentFactory.xContent(XContentType.JSON);
        XContentParser parser = createParser(xContent, response.getEntity().getContent());

        return AddOrRenewLeaseResponse.fromXContent(parser);
    }
}