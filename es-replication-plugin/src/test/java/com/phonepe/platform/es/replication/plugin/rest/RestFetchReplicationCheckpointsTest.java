package com.phonepe.platform.es.replication.plugin.rest;

import com.phonepe.platform.es.replication.plugin.ReplicationPluginESIntegTestCase;
import com.phonepe.platform.es.replicator.models.checkpoint.AllIndicesCheckpoints;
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

        index(indexName, "1", "{}");
        index(indexName, "2", "{}");
        index(indexName, "3", "{}");
        index(indexName, "4", "{}");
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

    private AllIndicesCheckpoints fetchReplicationCheckpoints() throws IOException {
        Request req = new Request("GET", RestFetchReplicationCheckpoints.URL);
      Response response = getRestClient()
                .performRequest(req);
        XContent xContent = XContentFactory.xContent(XContentType.JSON);
        XContentParser parser = createParser(xContent, response.getEntity().getContent());

        return AllIndicesCheckpoints.fromXContent(parser);
    }
}
