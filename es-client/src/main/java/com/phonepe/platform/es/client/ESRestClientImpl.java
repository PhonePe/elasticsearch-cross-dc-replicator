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

import com.codahale.metrics.MetricRegistry;
import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.PropertyAccessor;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.phonepe.platform.es.client.parsers.ShardRetentionLeaseResponseParser;
import com.phonepe.platform.es.replicator.models.*;
import com.phonepe.platform.es.replicator.models.changes.AliasAction;
import com.phonepe.platform.es.replicator.models.changes.AliasChanges;
import com.phonepe.platform.es.replicator.models.checkpoint.AllIndicesCheckpoints;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewLatestShardRetentionLeaseSequenceResult;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewRetentionLeaseRequest;
import com.phonepe.platform.es.replicator.models.leases.ESRetentionLease;
import lombok.extern.slf4j.Slf4j;
import org.apache.http.HttpEntity;
import org.apache.http.StatusLine;
import org.apache.http.entity.ContentType;
import org.apache.http.nio.entity.NByteArrayEntity;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.admin.indices.mapping.put.PutMappingRequest;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.*;
import org.elasticsearch.common.inject.Inject;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.nio.charset.Charset;
import java.util.List;
import java.util.Map;
import java.util.Optional;


@Slf4j
public class ESRestClientImpl implements ESClient {

    public static final XContentType RESPONSE_BODY_CONTENT_TYPE = XContentType.JSON;

    private final ObjectMapper mapper;

    private final RestClient restClient;

    private final ESClientMetricsHandler metricsHandler;

    private final ShardRetentionLeaseResponseParser shardRetentionLeaseResponseParser;

    @Inject
    public ESRestClientImpl(final RestClientBuilder restClientBuilder,
                            final MetricRegistry metricRegistry,
                            final ReplicatorClusterInfo replicatorClusterInfo) {
        this.mapper = initObjectMapper();
        this.restClient = restClientBuilder.build();
        this.metricsHandler = new ESClientMetricsHandler(metricRegistry, replicatorClusterInfo);
        this.shardRetentionLeaseResponseParser = new ShardRetentionLeaseResponseParser(this.mapper);
    }

    private static ObjectMapper initObjectMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.setSerializationInclusion(JsonInclude.Include.NON_NULL);
        mapper.setVisibility(PropertyAccessor.FIELD, JsonAutoDetect.Visibility.ANY);
        mapper.enable(JsonParser.Feature.ALLOW_UNQUOTED_FIELD_NAMES);
        return mapper;
    }

    @Override
    public GetIndexAndShardsMetadataResponse getIndexAndShardsMetadata(final FetchIndicesMetadataRequest fetchIndicesMetadataRequest) throws IOException {
        long startTime = System.currentTimeMillis();
        Request request = RequestConverters.fetchMetaData(fetchIndicesMetadataRequest);
        Response response = restClient.performRequest(request);
        GetIndexAndShardsMetadataResponse getIndexAndShardsMetadataResponse = parseEntity(response.getEntity(),
                GetIndexAndShardsMetadataResponse::fromXContent);
        long endTime = System.currentTimeMillis();
        metricsHandler.recordGetIndexAndShardsMetadataMetrics( endTime - startTime);
        return getIndexAndShardsMetadataResponse;
    }

    @Override
    public EsGetTranslogChangesResponse getShardTranslogs(final GetTranslogChangesRequest request) throws IOException {

        long startTime = System.currentTimeMillis();
        Request req = getTranslogChangeRequest(request);

        log.debug("Getting changes for indexName: {}, ShardId: {}, FromSeqNo: {}, ToSeqNo: {}, MaxBatchSizeInBytes: {}", request.getIndexName(),
                request.getShardId(), request.getFromSeqNo(), request.getToSeqNo(), request.getMaxBatchSizeInBytes());
        Response response = restClient.performRequest(req);
        long endTime = System.currentTimeMillis();
        metricsHandler.recordGetShardTranslogsMetrics(response, endTime - startTime);
        return mapper.readValue(response.getEntity().getContent(), EsGetTranslogChangesResponse.class);
    }

    private static Request getTranslogChangeRequest(GetTranslogChangesRequest request) {
        Request req = new Request("GET", "/_plugin/replication/shard/translog/changes");
        req.addParameter("indexName", request.getIndexName());
        req.addParameter("indexUUID", request.getIndexUUID());
        req.addParameter("shardId", String.valueOf(request.getShardId()));
        req.addParameter("fromSeqNo", String.valueOf(request.getFromSeqNo()));
        req.addParameter("toSeqNo", String.valueOf(request.getToSeqNo()));
        req.addParameter("maxBatchSizeInBytes", String.valueOf(request.getMaxBatchSizeInBytes()));
        req.addParameter("maxDocumentSizeInBatch", String.valueOf(request.getMaxDocumentSizeInBatch()));
        req.addParameter("legacyTranslogSupportEnabled", String.valueOf(request.isLegacyTranslogSupportEnabled()));
        return req;
    }

    @Override
    public ReplayTranslogChangesResponse replayShardChanges(final ReplayTranslogChangesRequest replayTranslogChangesRequest) throws IOException {
        long startTime = System.currentTimeMillis();
        Request request = RequestConverters.applyTranslog(replayTranslogChangesRequest);
        Response response = restClient.performRequest(request);
        ReplayTranslogChangesResponse replayTranslogChangesResponse = parseEntity(response.getEntity(),
                ReplayTranslogChangesResponse::fromXContent);
        long endTime = System.currentTimeMillis();
        metricsHandler.recordReplayShardChangesMetrics(startTime, endTime);
        return replayTranslogChangesResponse;
    }

    @Override
    public ReplayTranslogChangesResponse fetchAndReplayTranslogs(final FetchAndReplayRequest fetchAndReplayRequest,
                                                                 final String encryptedToken) throws IOException {
        long startTime = System.currentTimeMillis();

        log.debug("Calling fetch-and-replay for index: {}, shard: {}, largeTranslogDocId: {}, callbackUrl: {}",
                fetchAndReplayRequest.getIndexName(), fetchAndReplayRequest.getShardId(), fetchAndReplayRequest.getLargeTranslogDocumentId(), fetchAndReplayRequest.getCallbackUrl());

        RequestOptions.Builder optionsBuilder = RequestOptions.DEFAULT.toBuilder();
        optionsBuilder.addHeader("X-Replication-Sink-Token", encryptedToken);

        Request request = RequestConverters.fetchAndReplay(fetchAndReplayRequest);
        request.setOptions(optionsBuilder);

        Response response = restClient.performRequest(request);
        ReplayTranslogChangesResponse translogResponse = parseEntity(response.getEntity(),
                ReplayTranslogChangesResponse::fromXContent);

        long endTime = System.currentTimeMillis();
        metricsHandler.recordFetchAndReplayShardChangesMetrics(startTime, endTime);
        return translogResponse;
    }

    public AcknowledgedResponse createMappings(String indexName, String mappingSource, final String mappingType) throws IOException {
        long startTime = System.currentTimeMillis();

        PutMappingRequest putMappingRequest = new PutMappingRequest(indexName)
                .indicesOptions(IndicesOptions.strictSingleIndexNoExpandForbidClosed())
                .source(mappingSource, RESPONSE_BODY_CONTENT_TYPE);
        Request request = RequestConverters.createMapping(putMappingRequest);
        Response response = restClient.performRequest(request);
        AcknowledgedResponse acknowledgedResponse = parseEntity(response.getEntity(),
                AcknowledgedResponse::fromXContent);

        long endTime = System.currentTimeMillis();
        metricsHandler.recordCreateMappingMetrics(startTime, endTime);
        return acknowledgedResponse;
    }

    public static ContentType createContentType(final XContentType xContentType) {
        return ContentType.create(xContentType.mediaTypeWithoutParameters(), (Charset) null);
    }

    @Override
    public UpdateSettingsResponse updateSettings(String indexName,
                                                 Map<String, Object> settings) throws IOException {
        long startTime = System.currentTimeMillis();
        UpdateSettingRequest updateSettingRequest = new UpdateSettingRequest(indexName, settings);
        Request request = RequestConverters.createSettingRequest(updateSettingRequest);
        Response response = restClient.performRequest(request);
        UpdateSettingsResponse updateSettingsResponse = parseEntity(response.getEntity(),
                UpdateSettingsResponse::fromXContent);
        long endTime = System.currentTimeMillis();
        metricsHandler.recordUpdateSettingMetrics(startTime, endTime);
        return updateSettingsResponse;
    }

    @Override
    public StatusLine updateAlias(String indexName, List<AliasChanges> changedAliases) throws IOException {
        long startTime = System.currentTimeMillis();
        AliasAction aliases = AliasAction.builder().actions(changedAliases).build();
        Request req = new Request("POST", "/_aliases");
        XContentType requestBodyContentType = XContentType.JSON;
        log.info("Index name {} aliases name {}", indexName,changedAliases);
        req.setEntity(createEntity(aliases, requestBodyContentType));
        Response response = restClient.performRequest(req);
        long endTime = System.currentTimeMillis();
        metricsHandler.recordUpdateAliasMetrics(startTime, endTime);
        return response.getStatusLine();
    }

    @Override
    public CreateIndexResponse createIndex(final EsCreateIndexRequest createIndexRequest) throws IOException {
        long startTime = System.currentTimeMillis();
        Request request = RequestConverters.createIndex(createIndexRequest);
        Response response = restClient.performRequest(request);
        CreateIndexResponse createIndexResponse = parseEntity(response.getEntity(),
                CreateIndexResponse::fromXContent);
        long endTime = System.currentTimeMillis();
        metricsHandler.recordCreateIndexMetrics(startTime, endTime);
        return createIndexResponse;
    }

    @Override
    public AllIndicesCheckpoints getAllIndicesCheckpoints() throws IOException {
        long startTime = System.currentTimeMillis();
        Request req = new Request("GET", "_plugin/replication/index/checkpoints");
        Response response = restClient.performRequest(req);
        AllIndicesCheckpoints allIndicesCheckpoints = parseEntity(response.getEntity(), AllIndicesCheckpoints::fromXContent);
        long endTime = System.currentTimeMillis();
        metricsHandler.recordGetAllIndicesCheckpointMetrics(startTime, endTime);
        return allIndicesCheckpoints;
    }

    @Override
    public void addOrRenewRetentionLease(AddOrRenewRetentionLeaseRequest request) throws IOException {
         restClient.performRequest(RequestConverters.addOrRenewRetentionLeaseRequest(request));
    }

    @Override
    public AddOrRenewLatestShardRetentionLeaseSequenceResult retainLatestCheckpoints(String clusterId, String... indices) throws IOException {
        Response response = restClient.performRequest(RequestConverters.retainLatestCheckpoints(clusterId, indices));
        return parseEntity(response.getEntity(), AddOrRenewLatestShardRetentionLeaseSequenceResult::fromXContent);
    }

    @Override
    public Optional<ESRetentionLease> getShardRetentionLease(final String indexName, final int shardId) throws IOException {
        final Response response = restClient.performRequest(RequestConverters.shardRetentionLeaseWithCheckpointRequest(indexName, shardId));
        return shardRetentionLeaseResponseParser.parseRetentionLeaseWithCheckpoint(response.getEntity().getContent());
    }


    private static HttpEntity createEntity(ToXContent toXContent, XContentType xContentType) throws IOException {
        return createEntity(toXContent, xContentType, ToXContent.EMPTY_PARAMS);
    }

    private static HttpEntity createEntity(ToXContent toXContent, XContentType xContentType, ToXContent.Params toXContentParams)
            throws IOException {
        BytesRef source = XContentHelper.toXContent(toXContent, xContentType, toXContentParams, false).toBytesRef();
        return new NByteArrayEntity(source.bytes, source.offset, source.length, createContentType(xContentType));
    }

    private static <R> R parseEntity(HttpEntity entity,
                             CheckedFunction<XContentParser, R, IOException> entityParser)
            throws IOException {
        if (entity == null) {
            throw new IllegalStateException("Response body expected but not returned");
        }

        try (XContentParser parser = RESPONSE_BODY_CONTENT_TYPE.xContent()
                .createParser(XContentParserConfiguration.EMPTY, entity.getContent())) {
            return entityParser.apply(parser);
        }
    }

    @Override
    public StoreLargeTranslogResponse storeLargeTranslog(StoreLargeTranslogRequest request) throws IOException {
        long startTime = System.currentTimeMillis();
        Response response = restClient.performRequest(RequestConverters.storeLargeTranslog(request));
        StoreLargeTranslogResponse storeLargeTranslogResponse = mapper.readValue(response.getEntity().getContent(), StoreLargeTranslogResponse.class);
        long endTime = System.currentTimeMillis();
        metricsHandler.recordStoreLargeTranslogMetrics(startTime, endTime);
        return storeLargeTranslogResponse;
    }

    @Override
    public long deleteDocumentsOlderThan(String indexName, String timestampField, long olderThanEpochMillis) throws IOException {
        long startTime = System.currentTimeMillis();
        log.info("Deleting documents from index: {} where {} < {}", indexName, timestampField, olderThanEpochMillis);
        Response response = restClient.performRequest(
                RequestConverters.deleteByQueryOlderThan(indexName, timestampField, olderThanEpochMillis));
        int statusCode = response.getStatusLine().getStatusCode();
        if (statusCode != 200) {
            log.error("Failed to delete-by-query on index: {}, status code: {}", indexName, statusCode);
            throw new IOException("Failed to delete-by-query on index: " + indexName + ". Status code: " + statusCode);
        }
        final JsonNode responseNode = mapper.readTree(response.getEntity().getContent());
        final JsonNode deletedNode = responseNode.get("deleted");
        long deleted = deletedNode != null ? deletedNode.asLong() : 0L;
        long endTime = System.currentTimeMillis();
        metricsHandler.recordDeleteDocumentMetrics(startTime, endTime);
        log.info("Deleted {} document(s) from index: {} in {} ms", deleted, indexName, endTime - startTime);
        return deleted;
    }

    @Override
    public EsGetTranslogChangesResponse getTranslogFromDocument(String indexName, String documentId) throws IOException {
        long startTime = System.currentTimeMillis();
        log.debug("Fetching translog from document: {}", documentId);

        Response response = restClient.performRequest(RequestConverters.getDocumentFromIndex(indexName, documentId));

        int statusCode = response.getStatusLine().getStatusCode();
        if (statusCode != 200) {
            log.error("Failed to fetch large translog document: {}, status: {}", documentId, statusCode);
            throw new IOException("getTranslogFromDocument failed with status: " + statusCode);
        }
        long endTime = System.currentTimeMillis();
        metricsHandler.recordGetLargeTranslogMetrics(response, startTime, endTime);

        final JsonNode responseNode = mapper.readTree(response.getEntity().getContent());
        final JsonNode sourceNode = responseNode.get("_source");
        if (sourceNode == null || sourceNode.isNull()) {
            throw new IOException("No _source found in large translog document: " + documentId);
        }
        final StoredLargeTranslogDocument document =
                mapper.treeToValue(sourceNode, StoredLargeTranslogDocument.class);

        if(document != null && document.getTranslogResponse() != null) {
            log.info("Successfully fetched large translog document: {}", documentId);
            return document.getTranslogResponse();
        }
        throw new IOException("translogResponse is null in large translog document: " + documentId);
    }
}



