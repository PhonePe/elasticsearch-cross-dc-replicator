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
import com.phonepe.platform.es.replication.plugin.actions.stats.PluginStatsResponse;
import lombok.val;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.common.settings.Settings;

import java.io.IOException;
import java.util.stream.IntStream;

public class RestGetPluginStatsTest extends ReplicationPluginESIntegTestCase {

    public void testFetchStats() throws Exception {

        val indexName = "fetch_stats";
        prepareCreate(indexName)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 3)
                        .build())
                .get();
        ensureGreen();

        index(indexName, "_doc", "1", "{}");
        index(indexName, "_doc", "2", "{}");
        index(indexName, "_doc", "3", "{}");
        index(indexName, "_doc", "4", "{}");
        refresh(indexName);
        assertEquals(4, getDocCount(indexName));

        IntStream.range(0, 10).forEach(i -> {
            try {
                fetchStats();
            } catch (Exception e) {
                fail();
            }
        });

    }

    private PluginStatsResponse fetchStats() throws IOException {
        Request req = new Request("GET", RestGetPluginStats.URL);
        Response response = getRestClient()
                .performRequest(req);
        return MAPPER.readValue(response.getEntity().getContent(), PluginStatsResponse.class);
    }
}
