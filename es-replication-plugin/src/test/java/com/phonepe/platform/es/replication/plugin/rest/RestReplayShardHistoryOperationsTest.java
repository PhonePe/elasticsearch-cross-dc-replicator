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
import lombok.val;
import org.apache.http.entity.ContentType;
import org.apache.http.nio.entity.NByteArrayEntity;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.admin.indices.mapping.put.PutMappingRequest;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.nio.charset.Charset;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

public class RestReplayShardHistoryOperationsTest extends ReplicationPluginESIntegTestCase {

    public void testReplayShardHistoryOperations() throws Exception {

        val indexName = "replay_shard_history_operations";
        prepareCreate(indexName)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.replication.role", ClusterRole.SINK.name())
                        .build())
                .get();
        ensureGreen();

        val mapping = "{\"_doc\":{\"properties\":{\"schemaKey\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\",\"ignore_above\":256}}},\"schemaKeyUpdated\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\",\"ignore_above\":256}}}}}}";
        val mappingType = "_doc";
        updateMapping(indexName, mapping, mappingType);

        refresh(indexName);

        val indexAndDeleteTranslogs =
                MAPPER.readValue( "{\"changes\":[{\"translogBytes\":\"AgokNDBlNjgyNTAtZTkzMi00NTM0LWFmMzktMmQ3MWQzNjU5ZGQxBF9kb2M2LS0tCnNjaGVtYUtleTogIjM0YjY2NWUxLWJiYmYtNDJiNC04MjA2LWE1YzkyMTdmNjEyMCIKAAAAAAAAAAAB//////////8AAAAAAAAAAAAAAAAAAAABAAAAAA==\",\"seqNo\":0,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokMzkzZjg3NDAtZTQ0Ni00MzMyLTk2MGEtZGRiMWY5Y2MwOTYxBF9kb2M2LS0tCnNjaGVtYUtleTogImI2ZGRjNTE1LThlNjYtNGQ3MC05NzZjLTQ4Y2Y3NjRjNmUxNSIKAAAAAAAAAAAB//////////8AAAAAAAAAAQAAAAAAAAABAAAAAA==\",\"seqNo\":1,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokMGZiYjI1YjktNDE2NS00ODRmLWE4ZWEtZDc0OTc5NDFhN2ExBF9kb2M2LS0tCnNjaGVtYUtleTogIjEzODVlN2Q1LWY3ODktNGRiZS05NjgyLWQxZjhlNWQzZTFiYiIKAAAAAAAAAAAB//////////8AAAAAAAAAAgAAAAAAAAABAAAAAA==\",\"seqNo\":2,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokOGE5MTZkOWMtYzIxNi00MzNhLWFmY2MtOGQ5OWRkNDg0YzE4BF9kb2M2LS0tCnNjaGVtYUtleTogImZjNTgxNWE0LTZkNzktNDBlYy05YTIzLTA0ZGRhODY3NTZlYyIKAAAAAAAAAAAB//////////8AAAAAAAAAAwAAAAAAAAABAAAAAA==\",\"seqNo\":3,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokZjgwOGEzZGMtZWU3MS00NGQxLWFmMDYtYTBjMzUzYzczNDkwBF9kb2M2LS0tCnNjaGVtYUtleTogIjljNGZjZWVjLWM3MjYtNDExMi04NTNiLTY5MTIxNWFkNDZiZCIKAAAAAAAAAAAB//////////8AAAAAAAAABAAAAAAAAAABAAAAAA==\",\"seqNo\":4,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokYzg2ZDE5NjItNGQ3NC00Mjg3LWIyYjgtODg3MWRhZTMxY2FjBF9kb2M2LS0tCnNjaGVtYUtleTogImQ2ZmIxMzYzLWJhZDgtNGEzYy05NjYzLTgwZGZlODNkNmVhMiIKAAAAAAAAAAAB//////////8AAAAAAAAABQAAAAAAAAABAAAAAA==\",\"seqNo\":5,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokYjliZmQ3YWQtZTBhNS00YWMzLWEwZmYtZWJiZWExODA2ZDlkBF9kb2M2LS0tCnNjaGVtYUtleTogIjY4NjBiMGNhLTc5YWUtNDE2My05ZDE1LTkxYWRjY2NjYmIyYSIKAAAAAAAAAAAB//////////8AAAAAAAAABgAAAAAAAAABAAAAAA==\",\"seqNo\":6,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokNDA4MGU4YzAtYjc2MS00NTJhLTk3Y2ItMThiMjdjYjEyZGMwBF9kb2M2LS0tCnNjaGVtYUtleTogIjkzMzUyMzdhLTkyN2QtNDU2OS04NDk3LWY0ZjBlZDBmODQ4YiIKAAAAAAAAAAAB//////////8AAAAAAAAABwAAAAAAAAABAAAAAA==\",\"seqNo\":7,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokYTUwYTBlNzYtOGI5YS00NzUwLWE3NmItNTAwYjk0MzczZjhjBF9kb2M2LS0tCnNjaGVtYUtleTogImM5ZmQ5MjU3LTVjZjItNDgxNS05Y2Y5LTI3NWRjOTc5ZTZlYyIKAAAAAAAAAAAB//////////8AAAAAAAAACAAAAAAAAAABAAAAAA==\",\"seqNo\":8,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokMTI3MmIxMmItYTFiMi00NjViLWFhYWUtOThhMDMwOTQ4MTE4BF9kb2M2LS0tCnNjaGVtYUtleTogIjA2NzYwNGRiLTczZTktNDIzOC1hMmZlLTgxNjRmMWExNmRhNSIKAAAAAAAAAAAB//////////8AAAAAAAAACQAAAAAAAAABAAAAAA==\",\"seqNo\":9,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokNDBlNjgyNTAtZTkzMi00NTM0LWFmMzktMmQ3MWQzNjU5ZGQxBF9kb2M9LS0tCnNjaGVtYUtleVVwZGF0ZWQ6ICI5ODA4YTE0OS0zYjhhLTRjOWQtOGI3Yi1mY2YwOTA3ZjZkZGQiCgAAAAAAAAAAAv//////////AAAAAAAAAAoAAAAAAAAAAQAAAAAA\",\"seqNo\":10,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokMzkzZjg3NDAtZTQ0Ni00MzMyLTk2MGEtZGRiMWY5Y2MwOTYxBF9kb2M9LS0tCnNjaGVtYUtleVVwZGF0ZWQ6ICI2NGMwN2Q2YS1mMmNjLTRmMzQtYTgyMi1lN2U1MjBmODZlNGUiCgAAAAAAAAAAAv//////////AAAAAAAAAAsAAAAAAAAAAQAAAAAA\",\"seqNo\":11,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokMGZiYjI1YjktNDE2NS00ODRmLWE4ZWEtZDc0OTc5NDFhN2ExBF9kb2M9LS0tCnNjaGVtYUtleVVwZGF0ZWQ6ICI2NzlmOTg1Mi1jYzNhLTRiODEtYjdjNy0xMGZjODQ5YzVlNDMiCgAAAAAAAAAAAv//////////AAAAAAAAAAwAAAAAAAAAAQAAAAAA\",\"seqNo\":12,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokOGE5MTZkOWMtYzIxNi00MzNhLWFmY2MtOGQ5OWRkNDg0YzE4BF9kb2M9LS0tCnNjaGVtYUtleVVwZGF0ZWQ6ICI4YTAzMDIxOS03YmNjLTQzMGYtODdiNi0xYzM4ZDU0ZDk2YTUiCgAAAAAAAAAAAv//////////AAAAAAAAAA0AAAAAAAAAAQAAAAAA\",\"seqNo\":13,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokYzg2ZDE5NjItNGQ3NC00Mjg3LWIyYjgtODg3MWRhZTMxY2FjBF9kb2M9LS0tCnNjaGVtYUtleVVwZGF0ZWQ6ICI2NWQ5ZDU2ZS0zYzBjLTRhYjItYjVjZS02ZTdmMzkyOTlkMDUiCgAAAAAAAAAAAv//////////AAAAAAAAAA4AAAAAAAAAAQAAAAAA\",\"seqNo\":14,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokYjliZmQ3YWQtZTBhNS00YWMzLWEwZmYtZWJiZWExODA2ZDlkBF9kb2M9LS0tCnNjaGVtYUtleVVwZGF0ZWQ6ICJhODAzN2I5NC0zNjA3LTQwZTQtYTVjYi0zMjc1NDRlNzc5MzYiCgAAAAAAAAAAAv//////////AAAAAAAAAA8AAAAAAAAAAQAAAAAA\",\"seqNo\":15,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokNDA4MGU4YzAtYjc2MS00NTJhLTk3Y2ItMThiMjdjYjEyZGMwBF9kb2M9LS0tCnNjaGVtYUtleVVwZGF0ZWQ6ICJjNWMzMThiOC00N2Y5LTRkZTEtYmZhZi0zMTdlY2U5NTBjYWUiCgAAAAAAAAAAAv//////////AAAAAAAAABAAAAAAAAAAAQAAAAAA\",\"seqNo\":16,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AwYEX2RvYyQzOTNmODc0MC1lNDQ2LTQzMzItOTYwYS1kZGIxZjljYzA5NjEDX2lkG9/d3/O+NPnuOOvuN99vvetGvnXW9X/XHNPetQAAAAAAAAADAAAAAAAAABEAAAAAAAAAAQAAAAA=\",\"seqNo\":17,\"primaryTerm\":0,\"opType\":\"DELETE\"},{\"translogBytes\":\"AwYEX2RvYyQwZmJiMjViOS00MTY1LTQ4NGYtYThlYS1kNzQ5Nzk0MWE3YTEDX2lkG9H229uW/fuNeufuPOH/mvHmvne+Pe/eNWu2tQAAAAAAAAADAAAAAAAAABIAAAAAAAAAAQAAAAA=\",\"seqNo\":18,\"primaryTerm\":0,\"opType\":\"DELETE\"},{\"translogBytes\":\"AwYEX2RvYyQ4YTkxNmQ5Yy1jMjE2LTQzM2EtYWZjYy04ZDk5ZGQ0ODRjMTgDX2lkG/GvdenfXPnNtevuN92vmn3HPvHffXXePOHNfAAAAAAAAAADAAAAAAAAABMAAAAAAAAAAQAAAAA=\",\"seqNo\":19,\"primaryTerm\":0,\"opType\":\"DELETE\"},{\"translogBytes\":\"AwYEX2RvYyRiOWJmZDdhZC1lMGE1LTRhYzMtYTBmZi1lYmJlYTE4MDZkOWQDX2lkG2/W33e2nfntGufuGnN/mtH3/nm23mtfNOnfXQAAAAAAAAADAAAAAAAAABQAAAAAAAAAAQAAAAA=\",\"seqNo\":20,\"primaryTerm\":0,\"opType\":\"DELETE\"},{\"translogBytes\":\"AwYEX2RvYyRhNTBhMGU3Ni04YjlhLTQ3NTAtYTc2Yi01MDBiOTQzNzNmOGMDX2lkG2udGtHu+vvG/WvuO+dPmu+m/udNG/eN+93/HAAAAAAAAAACAAAAAAAAABUAAAAAAAAAAQAAAAA=\",\"seqNo\":21,\"primaryTerm\":0,\"opType\":\"DELETE\"}],\"documentIds\":[\"INDEX_40e68250-e932-4534-af39-2d71d3659dd1\",\"INDEX_393f8740-e446-4332-960a-ddb1f9cc0961\",\"INDEX_0fbb25b9-4165-484f-a8ea-d7497941a7a1\",\"INDEX_8a916d9c-c216-433a-afcc-8d99dd484c18\",\"INDEX_f808a3dc-ee71-44d1-af06-a0c353c73490\",\"INDEX_c86d1962-4d74-4287-b2b8-8871dae31cac\",\"INDEX_b9bfd7ad-e0a5-4ac3-a0ff-ebbea1806d9d\",\"INDEX_4080e8c0-b761-452a-97cb-18b27cb12dc0\",\"INDEX_a50a0e76-8b9a-4750-a76b-500b94373f8c\",\"INDEX_1272b12b-a1b2-465b-aaae-98a030948118\",\"INDEX_40e68250-e932-4534-af39-2d71d3659dd1\",\"INDEX_393f8740-e446-4332-960a-ddb1f9cc0961\",\"INDEX_0fbb25b9-4165-484f-a8ea-d7497941a7a1\",\"INDEX_8a916d9c-c216-433a-afcc-8d99dd484c18\",\"INDEX_c86d1962-4d74-4287-b2b8-8871dae31cac\",\"INDEX_b9bfd7ad-e0a5-4ac3-a0ff-ebbea1806d9d\",\"INDEX_4080e8c0-b761-452a-97cb-18b27cb12dc0\",\"DELETE_393f8740-e446-4332-960a-ddb1f9cc0961\",\"DELETE_0fbb25b9-4165-484f-a8ea-d7497941a7a1\",\"DELETE_8a916d9c-c216-433a-afcc-8d99dd484c18\",\"DELETE_b9bfd7ad-e0a5-4ac3-a0ff-ebbea1806d9d\",\"DELETE_a50a0e76-8b9a-4750-a76b-500b94373f8c\"],\"fromSeqNo\":0,\"maxSeqNoOfUpdatesOrDeletes\":21,\"lastSyncedGlobalCheckpoint\":21}",
                        EsGetTranslogChangesResponse.class);
        val deleted = Set.of("393f8740-e446-4332-960a-ddb1f9cc0961","b9bfd7ad-e0a5-4ac3-a0ff-ebbea1806d9d","0fbb25b9-4165-484f-a8ea-d7497941a7a1","8a916d9c-c216-433a-afcc-8d99dd484c18","a50a0e76-8b9a-4750-a76b-500b94373f8c");
        val totalDoc =  indexAndDeleteTranslogs.getDocumentIds().stream()
                .map(d -> d.replace("INDEX_","").replace("DELETE_",""))
                .collect(Collectors.toSet());
        val remaining = Sets.difference(totalDoc, deleted);
        val replayIndexAndDeleteResponse =
                replay(indexName, 0, indexAndDeleteTranslogs.getMaxSeqNoOfUpdatesOrDeletes(), indexAndDeleteTranslogs.getChanges());
        assertTrue(replayIndexAndDeleteResponse.isSuccess());
        refresh(indexName);

        var searchResponse  = client().prepareSearch()
                .setIndices(indexName)
                .setQuery(QueryBuilders.matchAllQuery())
                .setSize(100)
                .get();
        var allDocs = Arrays.stream(searchResponse.getHits().getHits()).map(SearchHit::getId).collect(Collectors.toSet());
        assertEquals(remaining.size(), allDocs.size());
        assertEquals(0, Sets.difference(remaining, allDocs).size());
        assertEquals(deleted.size(), Sets.difference(deleted, allDocs).size());

        val indexTranslogs =
                MAPPER.readValue( "{\"changes\":[{\"translogBytes\":\"AgokOGQ3ODgzYjQtZWQwYS00NzgyLWFjZDUtNTYyNzFkNWQ2NGQwBF9kb2M2LS0tCnNjaGVtYUtleTogIjMxMTExMGYwLWNjYTQtNGJhZi1iZjVmLWEzMDUyY2JlMjJiNyIKAAAAAAAAAAAB//////////8AAAAAAAAAFgAAAAAAAAABAAAAAA==\",\"seqNo\":22,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokZDI2NGZhOWUtMWVhMi00Y2MzLTk4MTEtODMwODAyZGQ3NWQwBF9kb2M2LS0tCnNjaGVtYUtleTogIjc0OGIwODk1LTY5NmMtNGU5Ny1hNjU4LWQ1ZjVhY2I5NGMzZSIKAAAAAAAAAAAB//////////8AAAAAAAAAFwAAAAAAAAABAAAAAA==\",\"seqNo\":23,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokYzQ0NWYyMzMtZWU4Ny00NWZhLWIxNDktZjUxY2YwY2FjODQ1BF9kb2M2LS0tCnNjaGVtYUtleTogIjkwNzBmYTdhLWEzMDktNDFhZC1hNzYwLTI3MzdjYzVmODFmNiIKAAAAAAAAAAAB//////////8AAAAAAAAAGAAAAAAAAAABAAAAAA==\",\"seqNo\":24,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokZmJkOTAyMTktNTdlMi00ODlkLThhMzAtZGQzMzBhMDU1YWIwBF9kb2M2LS0tCnNjaGVtYUtleTogImYyN2VmYjMyLTEzNjMtNGFmZS05ZTRmLWQwZTc2MTIxZDBkOCIKAAAAAAAAAAAB//////////8AAAAAAAAAGQAAAAAAAAABAAAAAA==\",\"seqNo\":25,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokYmQ5ZjI0YTYtOWE3My00YmQ2LThkNTUtYzgzNzlhYWM4YmMzBF9kb2M2LS0tCnNjaGVtYUtleTogIjU5ZjgzYTNkLTFmMWMtNGJhYy05M2U4LTBmYTFkZTk2Y2MzZSIKAAAAAAAAAAAB//////////8AAAAAAAAAGgAAAAAAAAABAAAAAA==\",\"seqNo\":26,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokN2NlYjI5ODgtYTgxYy00MTg3LTgzZjAtYWE4NTQ0MzNhNmQ2BF9kb2M2LS0tCnNjaGVtYUtleTogIjlmODQ4NjJlLWZiM2MtNGMyNC04YzVjLWExNGI3YjNjOTI2MCIKAAAAAAAAAAAB//////////8AAAAAAAAAGwAAAAAAAAABAAAAAA==\",\"seqNo\":27,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokNWI3ZmQ3ZWEtYzQ5Yy00YjIyLTk2ZTEtMDhhYTgyNjBiZDE2BF9kb2M2LS0tCnNjaGVtYUtleTogIjNkYjcwZDFjLTFkZjYtNDhmMS05ZTYwLWJlMjc3NTVjOTA1YSIKAAAAAAAAAAAB//////////8AAAAAAAAAHAAAAAAAAAABAAAAAA==\",\"seqNo\":28,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokYTM0YjQ2ODMtZjFlNS00NGMxLWI2NGEtMGY4YTUyNmFiZDRkBF9kb2M2LS0tCnNjaGVtYUtleTogIjRiYzQzMTc1LTUzNWItNDNmNi05MDFkLTVmOGI1MWY2M2YzZSIKAAAAAAAAAAAB//////////8AAAAAAAAAHQAAAAAAAAABAAAAAA==\",\"seqNo\":29,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokZDhhZjFhY2EtMTdhNi00ZWQ3LWExOGQtOGIzYTUyMjBhNjY5BF9kb2M2LS0tCnNjaGVtYUtleTogIjhiMjdmMWE3LTM4NmYtNDJkNi1iYzk3LTc3YWZiMTIwNmI3MCIKAAAAAAAAAAAB//////////8AAAAAAAAAHgAAAAAAAAABAAAAAA==\",\"seqNo\":30,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokYjI4OThhOGItMWZjMS00MTFjLWEyZTAtMDFiMjA4ZTI3ZjJlBF9kb2M2LS0tCnNjaGVtYUtleTogImVhYzhhYjVhLWJiYzctNGJlOC1iYmJjLTJlNWM3MjVhMGE3NyIKAAAAAAAAAAAB//////////8AAAAAAAAAHwAAAAAAAAABAAAAAA==\",\"seqNo\":31,\"primaryTerm\":0,\"opType\":\"INDEX\"}],\"documentIds\":[\"INDEX_8d7883b4-ed0a-4782-acd5-56271d5d64d0\",\"INDEX_d264fa9e-1ea2-4cc3-9811-830802dd75d0\",\"INDEX_c445f233-ee87-45fa-b149-f51cf0cac845\",\"INDEX_fbd90219-57e2-489d-8a30-dd330a055ab0\",\"INDEX_bd9f24a6-9a73-4bd6-8d55-c8379aac8bc3\",\"INDEX_7ceb2988-a81c-4187-83f0-aa854433a6d6\",\"INDEX_5b7fd7ea-c49c-4b22-96e1-08aa8260bd16\",\"INDEX_a34b4683-f1e5-44c1-b64a-0f8a526abd4d\",\"INDEX_d8af1aca-17a6-4ed7-a18d-8b3a5220a669\",\"INDEX_b2898a8b-1fc1-411c-a2e0-01b208e27f2e\"],\"fromSeqNo\":22,\"maxSeqNoOfUpdatesOrDeletes\":21,\"lastSyncedGlobalCheckpoint\":31}",
                        EsGetTranslogChangesResponse.class);

        val newDocs =  indexTranslogs.getDocumentIds().stream()
                .map(d -> d.replace("INDEX_",""))
                .collect(Collectors.toSet());

        val replayIndexResponse =
                replay(indexName, 0, indexTranslogs.getMaxSeqNoOfUpdatesOrDeletes(), indexTranslogs.getChanges());
        assertTrue(replayIndexResponse.isSuccess());
        refresh(indexName);

        searchResponse = client().prepareSearch()
                .setIndices(indexName)
                .setQuery(QueryBuilders.matchAllQuery())
                .setSize(100)
                .get();

        allDocs = Arrays.stream(searchResponse.getHits().getHits()).map(SearchHit::getId).collect(Collectors.toSet());
        assertEquals(remaining.size() + newDocs.size() , allDocs.size());
        assertEquals(0, Sets.difference(newDocs, allDocs).size());

    }

    public void testReplayShardHistoryOperationsMappingFailure() throws Exception {

        val indexName = "replay_shard_history_operations_v2";
        prepareCreate(indexName)
                .setSettings(Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.replication.role", ClusterRole.SINK.name())
                        .build())
                .get();
        ensureGreen();
        refresh(indexName);

        val indexAndDeleteTranslogs =
                MAPPER.readValue(" {\"changes\":[{\"translogBytes\":\"AgokMDg1MjEzYjAtY2NjNS00YzVhLWE3ODEtOTYwZWQ0OWZkMmY0BF9kb2NOv3gkMDg1MjEzYjAtY2NjNS00YzVhLWE3ODEtOTYwZWQ0OWZkMmY0eCRmMmVjNWU3NC1lOGNkLTQ5MDgtYTU3ZC03OWEwMDI3NjBjMmT/AAAAAAAAAAAB//////////8AAAAAAAAAAAAAAAAAAAABAAAAAAAAAAAAAAAA\",\"seqNo\":0,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokMTNhMjI2YTAtZTEyOS00YWQyLWEzNWEtMWJkMDMxNzY5NTg0BF9kb2NOv3gkMTNhMjI2YTAtZTEyOS00YWQyLWEzNWEtMWJkMDMxNzY5NTg0eCQyNzExMjNhNi1jOTFiLTQzYmYtYjMxZS01ZGNiNTY3ZDYzNzH/AAAAAAAAAAAB//////////8AAAAAAAAAAQAAAAAAAAABAAAAAAAAAAAAAAAA\",\"seqNo\":1,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokNGY1YTE3YTgtZGViYS00ZWMxLWJhYTYtYjllOGQ2OTQzZGExBF9kb2NOv3gkNGY1YTE3YTgtZGViYS00ZWMxLWJhYTYtYjllOGQ2OTQzZGExeCQyYzJkYjc2ZS1jMDlhLTQ5NTgtYmQ5MC04NzVkYTBmZmFjZjH/AAAAAAAAAAAB//////////8AAAAAAAAAAgAAAAAAAAABAAAAAAAAAAAAAAAA\",\"seqNo\":2,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokYzM2ODZkMDgtMGU5My00NzRkLTg2YTctYTBiMDE3ZWM1MTI4BF9kb2NOv3gkYzM2ODZkMDgtMGU5My00NzRkLTg2YTctYTBiMDE3ZWM1MTI4eCQzYjBkMjdiNS1mZjAyLTQ0YWQtOGY3Yi04NGIzOGRkYTBhNTb/AAAAAAAAAAAB//////////8AAAAAAAAAAwAAAAAAAAABAAAAAAAAAAAAAAAA\",\"seqNo\":3,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokOGIwMGM1MTItOTk4Ny00YzU5LTgyZTUtZmM5MTYyNDI4Y2ZjBF9kb2NOv3gkOGIwMGM1MTItOTk4Ny00YzU5LTgyZTUtZmM5MTYyNDI4Y2ZjeCRkNDcyNjFlZC0zODZlLTQ4YjgtYTZlNi0zMGFjNzUwMzdmMzD/AAAAAAAAAAAB//////////8AAAAAAAAABAAAAAAAAAABAAAAAAAAAAAAAAAA\",\"seqNo\":4,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokNDhmNmI0OTYtZmUyNC00YmFhLWE1N2YtNzhlYmRmODc0M2JmBF9kb2NOv3gkNDhmNmI0OTYtZmUyNC00YmFhLWE1N2YtNzhlYmRmODc0M2JmeCRmMWU1MDA1Yi05MWQzLTQ1M2ItYmIyNC1iMjIxM2YyODY3MGH/AAAAAAAAAAAB//////////8AAAAAAAAABQAAAAAAAAABAAAAAAAAAAAAAAAA\",\"seqNo\":5,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokYmQ1NzEzNmItOWRkMy00ODU3LTk5MTQtODliNGEzNGJkNmRlBF9kb2NOv3gkYmQ1NzEzNmItOWRkMy00ODU3LTk5MTQtODliNGEzNGJkNmRleCQxNTA2OTM3Yy0yMjBmLTQ1ZmItYWJkOC0zZTE0OTZhMzlkM2X/AAAAAAAAAAAB//////////8AAAAAAAAABgAAAAAAAAABAAAAAAAAAAAAAAAA\",\"seqNo\":6,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokZGQwMzU2NTctNTZiNC00MjcxLThiMTctZTZhYzA4NGQ2ZWM2BF9kb2NOv3gkZGQwMzU2NTctNTZiNC00MjcxLThiMTctZTZhYzA4NGQ2ZWM2eCQ5YWQ0YmQyMi1hMzdiLTRlN2UtOTAzNy02YTVkMGMxNzJmNzn/AAAAAAAAAAAB//////////8AAAAAAAAABwAAAAAAAAABAAAAAAAAAAAAAAAA\",\"seqNo\":7,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokNjE5NjlmOGEtODExNi00OGM5LTgwOTUtMjQ1NDVjZWFiMjVlBF9kb2NOv3gkNjE5NjlmOGEtODExNi00OGM5LTgwOTUtMjQ1NDVjZWFiMjVleCRmN2UzYjY1MS02NGJkLTRkYTMtYTJhYi01OGY1MjI3NjIzZDT/AAAAAAAAAAAB//////////8AAAAAAAAACAAAAAAAAAABAAAAAAAAAAAAAAAA\",\"seqNo\":8,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokOWNkNDIxYjItNGU4My00ODJhLTkwYjItMzdmZjgxOTFmNzVjBF9kb2NOv3gkOWNkNDIxYjItNGU4My00ODJhLTkwYjItMzdmZjgxOTFmNzVjeCRkOGYxODU4ZS01MTg1LTQ5ODctOTBiYi1mNTUzOTE5NTg4YWX/AAAAAAAAAAAB//////////8AAAAAAAAACQAAAAAAAAABAAAAAAAAAAAAAAAA\",\"seqNo\":9,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AgokOWNkNDIxYjItNGU4My00ODJhLTkwYjItMzdmZjgxOTFmNzVjBF9kb2NOv3gkOWNkNDIxYjItNGU4My00ODJhLTkwYjItMzdmZjgxOTFmNzVjeCQxMzhmYzgwNC1kNzFkLTRlNjQtOTE0ZC1hYTI4ODg2OWI4Mzb/AAAAAAAAAAAC//////////8AAAAAAAAACgAAAAAAAAABAAAAAAAAAAAAAAAA\",\"seqNo\":10,\"primaryTerm\":0,\"opType\":\"INDEX\"},{\"translogBytes\":\"AwYEX2RvYyQxM2EyMjZhMC1lMTI5LTRhZDItYTM1YS0xYmQwMzE3Njk1ODQDX2lkG9d2ttumtPntdvfuGndvmt+WvtW3dN9e+vefOAAAAAAAAAACAAAAAAAAAAsAAAAAAAAAAQAAAAA=\",\"seqNo\":11,\"primaryTerm\":0,\"opType\":\"DELETE\"},{\"translogBytes\":\"AwYEX2RvYyQ0ZjVhMTdhOC1kZWJhLTRlYzEtYmFhNi1iOWU4ZDY5NDNkYTEDX2lkG+H+Wte2vPnXm2vuHnNfm2muvm/XvHeveN3WtQAAAAAAAAACAAAAAAAAAAwAAAAAAAAAAQAAAAA=\",\"seqNo\":12,\"primaryTerm\":0,\"opType\":\"DELETE\"},{\"translogBytes\":\"AwYEX2RvYyQ2MTk2OWY4YS04MTE2LTQ4YzktODA5NS0yNDU0NWNlYWIyNWUDX2lkG+tfevX/GvvNdevuPHPfvNPeftuOeOXHmm9uXgAAAAAAAAACAAAAAAAAAA0AAAAAAAAAAQAAAAA=\",\"seqNo\":13,\"primaryTerm\":0,\"opType\":\"DELETE\"}],\"documentIds\":[\"INDEX_085213b0-ccc5-4c5a-a781-960ed49fd2f4\",\"INDEX_13a226a0-e129-4ad2-a35a-1bd031769584\",\"INDEX_4f5a17a8-deba-4ec1-baa6-b9e8d6943da1\",\"INDEX_c3686d08-0e93-474d-86a7-a0b017ec5128\",\"INDEX_8b00c512-9987-4c59-82e5-fc9162428cfc\",\"INDEX_48f6b496-fe24-4baa-a57f-78ebdf8743bf\",\"INDEX_bd57136b-9dd3-4857-9914-89b4a34bd6de\",\"INDEX_dd035657-56b4-4271-8b17-e6ac084d6ec6\",\"INDEX_61969f8a-8116-48c9-8095-24545ceab25e\",\"INDEX_9cd421b2-4e83-482a-90b2-37ff8191f75c\",\"INDEX_9cd421b2-4e83-482a-90b2-37ff8191f75c\",\"DELETE_13a226a0-e129-4ad2-a35a-1bd031769584\",\"DELETE_4f5a17a8-deba-4ec1-baa6-b9e8d6943da1\",\"DELETE_61969f8a-8116-48c9-8095-24545ceab25e\"],\"fromSeqNo\":0,\"maxSeqNoOfUpdatesOrDeletes\":13,\"lastSyncedGlobalCheckpoint\":13}",
                        EsGetTranslogChangesResponse.class);

        ReplayTranslogChangesResponse replayResponse =
                replay(indexName, 0, indexAndDeleteTranslogs.getMaxSeqNoOfUpdatesOrDeletes(), indexAndDeleteTranslogs.getChanges());
        assertFalse(replayResponse.isSuccess());
        assertEquals(ErrorCode.MAPPING_UPDATE_REQUIRED, replayResponse.getErrorCode());

    }

    private ReplayTranslogChangesResponse replay(String index, int shardId, long maxSeq, List<SerializedTranslog> translogs) throws IOException {
        Request req = new Request("POST", RestReplayShardHistoryOperations.URL);
        req.setJsonEntity(MAPPER.writeValueAsString(ReplayTranslogChangesRequest.builder()
                .indexName(index)
                .shardId(shardId)
                .maxSeqNoOfUpdatesOrDeletes(maxSeq)
                .translogs(translogs)
                .build()));
        Response response = getRestClient()
                .performRequest(req);
        return MAPPER.readValue(response.getEntity().getContent(), ReplayTranslogChangesResponse.class);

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
