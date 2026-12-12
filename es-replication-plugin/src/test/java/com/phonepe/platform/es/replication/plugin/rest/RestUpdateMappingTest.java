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
import lombok.val;
import org.apache.http.entity.ContentType;
import org.apache.http.nio.entity.NByteArrayEntity;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.admin.indices.mapping.put.PutMappingRequest;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.nio.charset.Charset;

public class RestUpdateMappingTest extends ReplicationPluginESIntegTestCase {

    public void testUpdateMapping() throws Exception {

        val indexName = "update_mapping";
        prepareCreate(indexName)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 3)
                        .build())
                .get();
        ensureGreen();

        val mapping = "{\"_doc\":{\"properties\":{\"252fabad-d873-4850-9d77-e273c5b30640\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\",\"ignore_above\":256}}},\"60048a61-7c3c-4a13-95cc-794ccf905c3b\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\",\"ignore_above\":256}}},\"807ba8f5-16ec-4f0f-a0fc-a88c6b6c999f\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\",\"ignore_above\":256}}},\"83e6da54-958a-4eeb-bd8e-f8f1b8a2fe93\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\",\"ignore_above\":256}}},\"f89b33ba-7c82-4a27-af55-b20ba015daea\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\",\"ignore_above\":256}}}}}}";
        val mappingType = "_doc";
        val response = updateMapping(indexName, mapping, mappingType);
        assertEquals(200, response.getStatusLine().getStatusCode());

    }

    private Response updateMapping(String index, String mappingSource, String mappingType) throws IOException {
        PutMappingRequest putMappingRequest = new PutMappingRequest(index)
                .indicesOptions(IndicesOptions.strictSingleIndexNoExpandForbidClosed())
                .type(mappingType)
                .source(mappingSource, XContentType.JSON);
        BytesRef source = XContentHelper.toXContent(putMappingRequest, XContentType.JSON, ToXContent.EMPTY_PARAMS, false).toBytesRef();

        Request req = new Request("POST", RestUpdateMapping.URL);
        req.addParameter("index", index);
        req.setEntity(new NByteArrayEntity(source.bytes, source.offset, source.length,
                ContentType.create(XContentType.JSON.mediaTypeWithoutParameters(), (Charset) null)));
        return getRestClient()
                .performRequest(req);

    }

}
