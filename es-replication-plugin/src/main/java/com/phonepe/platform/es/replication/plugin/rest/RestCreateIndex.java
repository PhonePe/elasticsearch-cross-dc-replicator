package com.phonepe.platform.es.replication.plugin.rest;

import com.phonepe.platform.es.replication.plugin.actions.index.CreateIndexAction;
import com.phonepe.platform.es.replication.plugin.actions.index.IndexCreationRequest;
import com.phonepe.platform.es.replicator.models.CreateIndexResponse;
import com.phonepe.platform.es.replication.plugin.utils.RestUtil;
import com.phonepe.platform.es.replicator.models.EsCreateIndexRequest;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.node.NodeClient;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.BytesRestResponse;
import org.elasticsearch.rest.RestController;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestStatus;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

@Slf4j
public class RestCreateIndex extends BaseRestHandler {
    public static final String URL = "/_plugin/replication/create/index";

    public RestCreateIndex(final Settings settings, final RestController restController) {}

    @Override
    public String getName() {
        return RestCreateIndex.class.getName();
    }

    @Override
    public List<Route> routes() {
        return Collections.singletonList(new Route(RestRequest.Method.POST, URL));
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) throws IOException {
        EsCreateIndexRequest createIndexRequest = EsCreateIndexRequest.fromXContent(request.contentParser());

        if (Strings.isNullOrEmpty(createIndexRequest.getIndexName())) {
            throw new IllegalArgumentException("IndexName can not be null or empty. Please pass indices for index creation");
        }

        return channel -> {
            IndexCreationRequest indexCreationRequest = new IndexCreationRequest(createIndexRequest.getIndexName(), createIndexRequest.getSettings());
            client.execute(CreateIndexAction.INSTANCE, indexCreationRequest, new ActionListener<>() {
                @Override
                @SneakyThrows
                public void onResponse(AcknowledgedResponse acknowledgedResponse) {
                    CreateIndexResponse createIndexResponse = new CreateIndexResponse(acknowledgedResponse.isAcknowledged());
                    XContentBuilder builder = XContentFactory.jsonBuilder();
                    BytesRestResponse response = new BytesRestResponse(RestStatus.OK,
                            createIndexResponse.toXContent(builder, ToXContent.EMPTY_PARAMS));
                    channel.sendResponse(response);
                }

                @SneakyThrows
                @Override
                public void onFailure(Exception e) {
                    log.error("Error creating index: {}", indexCreationRequest.getIndices(), e);

                    CreateIndexResponse.CreateIndexResponseBuilder createIndexResponseBuilder = CreateIndexResponse.builder()
                            .success(false)
                            .errorMessage(e.getLocalizedMessage());

                    channel.sendResponse(RestUtil.internalServerError(createIndexResponseBuilder.build()));
                }
            });
        };
    }
}

