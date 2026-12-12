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

package com.phonepe.platform.es.client;


import com.phonepe.platform.es.replicator.models.*;
import com.phonepe.platform.es.replicator.models.changes.AliasChanges;
import com.phonepe.platform.es.replicator.models.checkpoint.AllIndicesCheckpoints;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewLatestShardRetentionLeaseSequenceResult;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewRetentionLeaseRequest;
import com.phonepe.platform.es.replicator.models.leases.ESRetentionLease;
import org.apache.http.StatusLine;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public interface ESClient {
    GetIndexAndShardsMetadataResponse getIndexAndShardsMetadata(FetchIndicesMetadataRequest request) throws IOException;

    EsGetTranslogChangesResponse getShardTranslogs(GetTranslogChangesRequest request) throws IOException;

    ReplayTranslogChangesResponse replayShardChanges(ReplayTranslogChangesRequest request) throws IOException;

    ReplayTranslogChangesResponse fetchAndReplayTranslogs(FetchAndReplayRequest request, String encryptedToken) throws IOException;

    AcknowledgedResponse createMappings(String indexName, String mappingSource, final String mappingType) throws IOException;

    UpdateSettingsResponse updateSettings(String indexName, Map<String, Object> settings) throws IOException;

    StatusLine updateAlias(String indexName, List<AliasChanges> changedAliases) throws IOException;

    CreateIndexResponse createIndex(EsCreateIndexRequest createIndexRequest) throws IOException;

    AllIndicesCheckpoints getAllIndicesCheckpoints() throws IOException;

    void addOrRenewRetentionLease(AddOrRenewRetentionLeaseRequest request) throws IOException;

    AddOrRenewLatestShardRetentionLeaseSequenceResult retainLatestCheckpoints(String clusterId, String... indices) throws IOException;

    Optional<ESRetentionLease> getShardRetentionLease(String indexName, int shardId) throws IOException;

    StoreLargeTranslogResponse storeLargeTranslog(StoreLargeTranslogRequest request) throws IOException;

    long deleteDocumentsOlderThan(String indexName, String timestampField, long olderThanEpochMillis) throws IOException;

    EsGetTranslogChangesResponse getTranslogFromDocument(String indexName, String documentId) throws IOException;

}
