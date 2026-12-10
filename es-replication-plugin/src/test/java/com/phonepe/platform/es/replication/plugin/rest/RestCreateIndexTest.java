package com.phonepe.platform.es.replication.plugin.rest;

import com.phonepe.platform.es.replication.plugin.ReplicationPluginESIntegTestCase;
import com.phonepe.platform.es.replicator.models.CreateIndexResponse;
import com.phonepe.platform.es.replicator.models.EsCreateIndexRequest;
import java.io.IOException;
import java.util.HashMap;
import lombok.val;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.xcontent.XContent;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;

public class RestCreateIndexTest extends ReplicationPluginESIntegTestCase {


    public void testCreateIndexRequest() throws Exception {
        val indexName = "creation_test";
        val settingMap = new HashMap<String, Object>();
        settingMap.put("index.number_of_shards", "3");
        settingMap.put("index.number_of_replicas", "0");
        settingMap.put("index.refresh_interval", "1s");
        settingMap.put("index.max_result_window", "2147483647");
        settingMap.put("index.max_inner_result_window", "2147483647");
        settingMap.put("index.max_docvalue_fields_search", "200");
        settingMap.put("index.max_script_fields", "32");
        settingMap.put("index.max_ngram_diff", "1");
        settingMap.put("index.max_shingle_diff", "3");
        settingMap.put("index.max_refresh_listeners", "1000");

        val body = new EsCreateIndexRequest(indexName, settingMap);
        val createIndexSuccess = createIndexRequest(body);
        assertTrue(createIndexSuccess.isSuccess());

        val createIndexFailure = createIndexRequest(body);
        assertFalse(createIndexFailure.isSuccess());

    }

    private CreateIndexResponse createIndexRequest(EsCreateIndexRequest esCreateIndexRequest) throws IOException {
        Request req = new Request("POST", RestCreateIndex.URL);
        req.setJsonEntity(MAPPER.writeValueAsString(esCreateIndexRequest));
        Response response = null;
        try {
            response = getRestClient()
                    .performRequest(req);
        } catch (ResponseException re) {
            response = re.getResponse();
        }
        XContent xContent = XContentFactory.xContent(XContentType.JSON);
        XContentParser parser = createParser(xContent, response.getEntity().getContent());

        return CreateIndexResponse.fromXContent(parser);
    }
}
