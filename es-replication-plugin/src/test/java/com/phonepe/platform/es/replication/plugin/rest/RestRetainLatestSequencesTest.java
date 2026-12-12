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
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewLatestShardRetentionLeaseSequenceResult;
import lombok.val;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xcontent.XContent;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;

public class RestRetainLatestSequencesTest extends ReplicationPluginESIntegTestCase {

    public void testRetainLatestSequence() throws Exception {
        val indexName = "retain_latest_sequence";
        prepareCreate(indexName)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 1)
                        .build())
                .get();

        ensureGreen();

        index(indexName, "_doc", "1", "{}");
        index(indexName, "_doc", "2", "{}");
        index(indexName, "_doc", "3", "{}");
        index(indexName, "_doc", "4", "{}");
        flushAndRefresh(indexName);
        assertEquals(4, getDocCount(indexName));
        Thread.sleep(5_000);
        val clusterId =  testClusterId();
        final var resp = addRetentionLease(clusterId);
        assertEquals(1,  resp.getResult().size());
        assertEquals(3,  resp.getResult().get(0).getRetainedSequenceNumber());

        index(indexName, "_doc", "3", "{}");
        index(indexName, "_doc", "4", "{}");
        index(indexName, "_doc", "5", "{}");
        flushAndRefresh(indexName);
        Thread.sleep(5_000);
        assertEquals(5, getDocCount(indexName));


        final var resp1 = addRetentionLease(clusterId);
        assertEquals(1,  resp1.getResult().size());
        assertEquals(6,  resp1.getResult().get(0).getRetainedSequenceNumber());

        waitNoPendingTasksOnAll();


    }

    private AddOrRenewLatestShardRetentionLeaseSequenceResult addRetentionLease(String clusterId) throws IOException {
        Request req = new Request("POST", RestRetainLatestSequences.URL);
        req.addParameter("index", "retain_latest_sequence");
        req.addParameter("clusterId", clusterId);
        Response response = getRestClient()
                .performRequest(req);

        XContent xContent = XContentFactory.xContent(XContentType.JSON);
        XContentParser parser = createParser(xContent, response.getEntity().getContent());


        return AddOrRenewLatestShardRetentionLeaseSequenceResult.fromXContent(parser);
    }
}