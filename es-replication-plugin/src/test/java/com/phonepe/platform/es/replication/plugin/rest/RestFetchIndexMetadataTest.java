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
import com.phonepe.platform.es.replicator.models.GetIndexAndShardsMetadataResponse;
import lombok.val;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xcontent.XContent;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import java.util.stream.IntStream;

public class RestFetchIndexMetadataTest extends ReplicationPluginESIntegTestCase {


    public void testIndexMetadata() throws Exception {

        val indexName = "index_metadata";
        prepareCreate(indexName)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 3)
                        .build())
                .get();
        val index = resolveIndex(indexName);
        ensureGreen();

        //insert Documents
        IntStream.range(0, 5).forEach(i -> {
            val documentId = UUID.randomUUID().toString();
            index(indexName, "_doc", documentId, Map.of("key", UUID.randomUUID().toString()));
        });

        refresh(indexName);
        assertEquals(5, getDocCount(indexName));

        val res = fetchIndexMetadata(index.getName(), index.getUUID());
        assertNotNull(res.getCurrentNodeId());
        assertEquals(1, res.getIndexMetadatas().size());
        val esIndexMetadata = res.getIndexMetadatas().get(0);
        assertEquals(indexName, esIndexMetadata.getIndexName());
        assertEquals(index.getUUID(), esIndexMetadata.getIndexUUID());
        assertEquals(3, esIndexMetadata.getNoOfShards());

    }

    public void testIndexMetadataException() throws Exception {
        try {
            fetchIndexMetadata(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        } catch (Exception e) {
            return;
        }
        fail();
    }


    private GetIndexAndShardsMetadataResponse fetchIndexMetadata(String indexName, String indexUUID) throws IOException {
        Request req = new Request("GET", RestFetchIndexMetadata.URL);
        req.addParameter("indexName", indexName);
        req.addParameter("indexUUID", indexUUID);
        Response response = getRestClient()
                .performRequest(req);
        XContent xContent = XContentFactory.xContent(XContentType.JSON);
        XContentParser parser = createParser(xContent, response.getEntity().getContent());

        return GetIndexAndShardsMetadataResponse.fromXContent(parser);
    }
}
