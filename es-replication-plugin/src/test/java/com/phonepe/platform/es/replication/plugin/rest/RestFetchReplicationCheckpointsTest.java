package com.phonepe.platform.es.replication.plugin.rest;

import com.phonepe.platform.es.replication.plugin.ReplicationPluginESIntegTestCase;
import com.phonepe.platform.es.replication.plugin.actions.metadata.checkpoint.FetchCheckpointsResponse;
import lombok.val;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xcontent.XContent;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;

public class RestFetchReplicationCheckpointsTest  extends ReplicationPluginESIntegTestCase {


    public void testFetchReplicationCheckpoints() throws Exception {

        val indexName = "fetch_replication_checkpoints";
        prepareCreate(indexName)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 3)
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

        val res = fetchReplicationCheckpoints();
        assertNotNull(res.getCheckpointsMetadata());
        val indexCheckpointsOptional = res.getCheckpointsMetadata().stream()
                .filter(indexCheckpoint -> indexCheckpoint.getIndexName().equals(indexName))
                .findAny();
        assertTrue(indexCheckpointsOptional.isPresent());
        assertEquals(3, indexCheckpointsOptional.get().getShardsCheckpointMetadata().size());
    }

    private FetchCheckpointsResponse fetchReplicationCheckpoints() throws IOException {
        Request req = new Request("GET", RestFetchReplicationCheckpoints.URL);
      Response response = getRestClient()
                .performRequest(req);
        XContent xContent = XContentFactory.xContent(XContentType.JSON);
        XContentParser parser = createParser(xContent, response.getEntity().getContent());

        return FetchCheckpointsResponse.fromXContent(parser);
    }
}
