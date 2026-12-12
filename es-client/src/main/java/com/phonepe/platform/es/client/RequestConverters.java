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
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewRetentionLeaseRequest;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.val;
import org.apache.http.HttpEntity;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.methods.HttpDelete;
import org.apache.http.entity.ContentType;
import org.apache.http.nio.entity.NByteArrayEntity;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.admin.indices.mapping.put.PutMappingRequest;
import org.elasticsearch.client.Request;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.nio.charset.Charset;
import java.util.StringJoiner;


@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class RequestConverters {
    static final XContentType REQUEST_BODY_CONTENT_TYPE = XContentType.JSON;

    static Request applyTranslog(ReplayTranslogChangesRequest replayTranslogChangesRequest) throws IOException {
        Request request = new Request(HttpPost.METHOD_NAME, "_plugin/replication/translog/replay");
        request.setEntity(createEntity(replayTranslogChangesRequest, REQUEST_BODY_CONTENT_TYPE));
        return request;
    }

    static Request fetchAndReplay(FetchAndReplayRequest fetchAndReplayRequest) throws IOException {
        Request request = new Request(HttpPost.METHOD_NAME, "_plugin/replication/translog/fetch-and-replay");
        request.setEntity(createEntity(fetchAndReplayRequest, REQUEST_BODY_CONTENT_TYPE));
        return request;
    }

    static Request fetchMetaData(FetchIndicesMetadataRequest getIndexAndShardsMetadataRequest) {
        Request request =  new Request(HttpGet.METHOD_NAME, "_plugin/replication/index/metadata");
        request.addParameter("indexName", getIndexAndShardsMetadataRequest.getIndexName());
        request.addParameter("indexUUID", getIndexAndShardsMetadataRequest.getIndexUuid());
        return request;
    }

    static Request createMapping(PutMappingRequest putMappingRequest) throws IOException {
        validateRequest(putMappingRequest);
        Request request = new Request(HttpPost.METHOD_NAME, "/_plugin/replication/metadata/update");

        val sj = new StringJoiner(",");
        for (final String index : putMappingRequest.indices()) {
            sj.add(index);
        }

        request.addParameter("index",  sj.toString());
        request.setJsonEntity(putMappingRequest.source());
        return request;
    }

    static Request createSettingRequest(UpdateSettingRequest updateSettingRequest) throws IOException {
        Request request = new Request(HttpPost.METHOD_NAME, "/_plugin/replication/settings/update");
        request.setEntity(createEntity(updateSettingRequest, REQUEST_BODY_CONTENT_TYPE));
        return request;
    }

    static Request addOrRenewRetentionLeaseRequest(AddOrRenewRetentionLeaseRequest addOrRenewRetentionLeaseRequest) throws IOException {
        Request request = new Request(HttpPost.METHOD_NAME, "_plugin/replication/lease");
        request.setEntity(createEntity(addOrRenewRetentionLeaseRequest, REQUEST_BODY_CONTENT_TYPE));
        return request;
    }

    static Request retainLatestCheckpoints(String clusterId, String... indices) {
        Request request = new Request(HttpPost.METHOD_NAME, "/_plugin/replication/lease/retain");
        request.addParameter("index", String.join(",", indices));
        request.addParameter("clusterId", clusterId);
        return request;
    }

    static Request createIndex(EsCreateIndexRequest createIndexRequest) throws IOException {
        Request request = new Request(HttpPost.METHOD_NAME, "_plugin/replication/create/index");
        request.setEntity(createEntity(createIndexRequest, REQUEST_BODY_CONTENT_TYPE));
        return request;
    }

    static HttpEntity createEntity(ToXContent toXContent, XContentType xContentType) throws IOException {
        return createEntity(toXContent, xContentType, ToXContent.EMPTY_PARAMS);
    }

    static HttpEntity createEntity(ToXContent toXContent, XContentType xContentType, ToXContent.Params toXContentParams)
            throws IOException {
        BytesRef source = XContentHelper.toXContent(toXContent, xContentType, toXContentParams, false).toBytesRef();
        return new NByteArrayEntity(source.bytes, source.offset, source.length, createContentType(xContentType));
    }

    public static ContentType createContentType(final XContentType xContentType) {
        return ContentType.create(xContentType.mediaTypeWithoutParameters(), (Charset) null);
    }

    private static void validateRequest(ActionRequest request) {
        ActionRequestValidationException validationException = request.validate();
        if (validationException != null && !validationException.validationErrors()
                .isEmpty()) {
            throw validationException;
        }
    }

    public static Request shardRetentionLeaseWithCheckpointRequest(final String indexName, final int shardId) {
        final Request req = new Request("GET", String.format("/%s/_stats", indexName));
        req.addParameter("level", "shards");
        req.addParameter("filter_path",
                String.format("**.shards.%s.retention_leases.*,**.shards.%s.seq_no.local_checkpoint,**.shards.%s.routing.primary",
                        shardId, shardId, shardId));
        return req;
    }

    static Request storeLargeTranslog(StoreLargeTranslogRequest request) throws IOException {
        Request req = new Request(HttpPost.METHOD_NAME, "/_plugin/replication/translog/store");
        req.setEntity(createEntity(request, REQUEST_BODY_CONTENT_TYPE));
        return req;
    }

    static Request deleteDocumentFromIndex(String indexName, String documentId) {
        return new Request(HttpDelete.METHOD_NAME, String.format("/%s/_doc/", indexName)  + documentId);
    }

    static Request deleteByQueryOlderThan(String indexName, String timestampField, long olderThanEpochMillis) {
        Request request = new Request(HttpPost.METHOD_NAME, String.format("/%s/_delete_by_query", indexName));
        request.setJsonEntity(String.format(
                "{\"query\":{\"range\":{\"%s\":{\"lt\":%d}}}}", timestampField, olderThanEpochMillis));
        return request;
    }

    static Request getDocumentFromIndex(String indexName, String documentId) {
        return new Request(HttpGet.METHOD_NAME, String.format("/%s/_doc/", indexName) + documentId);
    }
}
