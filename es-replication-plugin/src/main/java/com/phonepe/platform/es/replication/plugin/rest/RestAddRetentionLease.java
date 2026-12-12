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

import com.phonepe.platform.es.replication.plugin.leases.RetentionLeaseUtil;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewLeaseResponse;
import com.phonepe.platform.es.replicator.models.leases.AddOrRenewRetentionLeaseRequest;
import lombok.val;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.client.node.NodeClient;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.seqno.RetentionLeaseAlreadyExistsException;
import org.elasticsearch.index.seqno.RetentionLeaseInvalidRetainingSeqNoException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.rest.*;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

public class RestAddRetentionLease extends BaseRestHandler {
    public static final String URL = "/_plugin/replication/lease";
    private static final Logger log = LogManager.getLogger(RestAddRetentionLease.class);
    public RestAddRetentionLease(final Settings settings, final RestController restController) {}

    @Override
    public String getName() {
        return RestAddRetentionLease.class.getName();
    }

    @Override
    public List<Route> routes() {
        return Collections.singletonList(new Route(RestRequest.Method.POST, URL));
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) throws IOException {
        AddOrRenewRetentionLeaseRequest leaseRequest = AddOrRenewRetentionLeaseRequest.fromXContent(request.contentParser());

        if (leaseRequest.getClusterId() == null) {
            throw new IllegalArgumentException("ClusterID is must while adding a retention lease");
        }

        log.debug("Got retention lease request {}", leaseRequest);
        return channel -> {
            ShardId shardId = new ShardId(leaseRequest.getIndexName(), leaseRequest.getIndexUUID(), leaseRequest.getShardId());
            val retentionLeaseId = RetentionLeaseUtil.retentionLeaseIdForShard(leaseRequest.getClusterId(), "esr", shardId);

            try {
                RetentionLeaseUtil.asyncAddRetentionLease(shardId, retentionLeaseId, leaseRequest.getRetainingSequenceNumber(),
                        client, new ActionListener<>() {
                            @Override
                            public void onResponse(ActionResponse.Empty empty) {
                                sendSuccess(channel, AddOrRenewLeaseResponse.Result.ADDED);
                            }

                            @Override
                            public void onFailure(Exception e) {
                                log.info("Exception class encountered {}", e.getClass().getName());
                                if (e instanceof RemoteTransportException) {
                                    val rte = (RemoteTransportException) e;
                                    if (rte.getRootCause() instanceof RetentionLeaseAlreadyExistsException) {
                                        renewLease(client, channel, shardId, retentionLeaseId, leaseRequest);
                                    } else {
                                        log.error("Error adding retention lease ", e);
                                        sendError(channel, AddOrRenewLeaseResponse.Result.UNKNOWN, e);
                                    }
                                    return;
                                }

                                log.error("Error adding retention lease ", e);
                                sendError(channel, AddOrRenewLeaseResponse.Result.UNKNOWN, e);
                            }
                        });
            } catch (RetentionLeaseAlreadyExistsException e) {
                log.error("Error adding retention relase.. Lease already exists ", e);
                renewLease(client, channel, shardId, retentionLeaseId, leaseRequest);
            }
        };
    }

    private static void renewLease(NodeClient client, RestChannel channel, ShardId shardId, String retentionLeaseId, AddOrRenewRetentionLeaseRequest leaseRequest) {
        RetentionLeaseUtil.asyncRenewRetentionLease(shardId, retentionLeaseId, leaseRequest.getRetainingSequenceNumber(), client, new ActionListener<ActionResponse.Empty>() {
            @Override
            public void onResponse(ActionResponse.Empty empty) {
                sendSuccess(channel, AddOrRenewLeaseResponse.Result.RENEWED);
            }

            @Override
            public void onFailure(Exception e) {
                if (e instanceof RetentionLeaseInvalidRetainingSeqNoException
                        || (e instanceof RemoteTransportException && e.getCause() instanceof RetentionLeaseInvalidRetainingSeqNoException) ) {
                    sendError(channel, AddOrRenewLeaseResponse.Result.INVALID_RETAINING_SEQNO, e);
                } else {
                    log.error("Error renewing retention lease ", e);
                    sendError(channel, AddOrRenewLeaseResponse.Result.UNKNOWN, e);
                }
            }
        });
    }


    private static void sendSuccess(RestChannel channel, AddOrRenewLeaseResponse.Result result) {
        try {
            BytesRestResponse response = toResponse(true, RestStatus.OK, result, null);
            channel.sendResponse(response);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private static void sendError(RestChannel channel,
                                  AddOrRenewLeaseResponse.Result result,
                                  Exception exception) {
        try {
            BytesRestResponse response = toResponse(false, RestStatus.INTERNAL_SERVER_ERROR, result, exception);
            channel.sendResponse(response);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private static BytesRestResponse toResponse(boolean value,
                                                RestStatus ok,
                                                AddOrRenewLeaseResponse.Result result,
                                                Exception exception) throws IOException {
        AddOrRenewLeaseResponse leaseResponse = AddOrRenewLeaseResponse.builder()
                .success(value)
                .result(result)
                .errorMessage(exception != null ? exception.getMessage(): null)
                .build();
        XContentBuilder builder = XContentFactory.jsonBuilder();
        return new BytesRestResponse(ok,
                leaseResponse.toXContent(builder, ToXContent.EMPTY_PARAMS));
    }
}

