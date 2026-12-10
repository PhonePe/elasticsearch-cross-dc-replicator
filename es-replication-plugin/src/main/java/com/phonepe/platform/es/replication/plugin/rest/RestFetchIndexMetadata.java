package com.phonepe.platform.es.replication.plugin.rest;

import com.phonepe.platform.es.replication.plugin.actions.metadata.indices.FetchIndicesMetadataResponse;
import com.phonepe.platform.es.replication.plugin.actions.metadata.indices.FetchIndexMetadataAction;
import com.phonepe.platform.es.replication.plugin.actions.metadata.indices.GetIndexAndShardsMetadataRequest;
import com.phonepe.platform.es.replicator.models.GetIndexAndShardsMetadataResponse;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.client.node.NodeClient;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.rest.*;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;

import java.io.IOException;
import java.util.Collections;
import java.util.List;


@Slf4j
public class RestFetchIndexMetadata extends BaseRestHandler {
    public static final String URL = "/_plugin/replication/index/metadata";

    public RestFetchIndexMetadata(final Settings settings, final RestController controller) {
    }

    @Override
    public List<Route> routes() {
        return Collections.singletonList(new Route(RestRequest.Method.GET, URL));
    }

    @Override
    public String getName() {
        return RestFetchIndexMetadata.class.getName();
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient nodeClient) {
        String indexName = request.param("indexName");
        String indexUUID = request.param("indexUUID");

        GetIndexAndShardsMetadataRequest req  = new GetIndexAndShardsMetadataRequest(indexName, indexUUID);

        return channel -> nodeClient.execute(FetchIndexMetadataAction.INSTANCE, req, new ActionListener<>() {
            @SneakyThrows
            @Override
            public void onResponse(final FetchIndicesMetadataResponse response) {
                try {
                    XContentBuilder builder = XContentFactory.jsonBuilder();

                    GetIndexAndShardsMetadataResponse res = GetIndexAndShardsMetadataResponse.builder()
                            .currentNodeId(nodeClient.getLocalNodeId())
                            .indexMetadatas(response.getIndexMetadatas())
                            .build();

                    channel.sendResponse(
                            new BytesRestResponse(RestStatus.OK, res.toXContent(builder, ToXContent.EMPTY_PARAMS)));
                } catch (Exception e) {
                    log.error("Error processing response ", e);
                }
            }

            @SneakyThrows(IOException.class)
            @Override
            public void onFailure(final Exception e) {
                log.error("Error while fetching index metadata ", e);
                channel.sendResponse(new BytesRestResponse(channel, e));
            }
        });
    }
}
