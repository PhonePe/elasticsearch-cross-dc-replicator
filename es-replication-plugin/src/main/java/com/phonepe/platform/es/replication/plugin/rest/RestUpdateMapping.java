package com.phonepe.platform.es.replication.plugin.rest;

import lombok.extern.slf4j.Slf4j;
import lombok.val;
import org.elasticsearch.action.admin.indices.mapping.put.PutMappingRequest;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.client.node.NodeClient;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.RestController;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.action.RestToXContentListener;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;


@Slf4j
public class RestUpdateMapping extends BaseRestHandler {

    public static final String URL = "/_plugin/replication/metadata/update";

    @Override
    public String getName() {
        return RestUpdateMapping.class.getName();
    }

    public RestUpdateMapping(final Settings settings, final RestController restController) {

    }

    @Override
    public List<Route> routes() {
        return Collections.singletonList(new Route(RestRequest.Method.POST, URL ));
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) throws IOException {
        Map<String, Object> sourceAsMap = XContentHelper.convertToMap(request.requiredContent(), false,
                request.getXContentType()).v2();

        val indices = request.param("index");
        if (Strings.isNullOrEmpty(indices)) {
            throw new IllegalArgumentException("Index can not be null or empty. Please pass indices on which the mapping should be applied");
        }

        PutMappingRequest putMappingRequest = new PutMappingRequest(Strings.splitStringByCommaToArray(indices));
        putMappingRequest.type(MapperService.SINGLE_MAPPING_NAME);
        putMappingRequest.source(sourceAsMap);
        putMappingRequest.timeout(request.paramAsTime("timeout", putMappingRequest.timeout()));
        putMappingRequest.masterNodeTimeout(request.paramAsTime("master_timeout", putMappingRequest.masterNodeTimeout()));
        putMappingRequest.indicesOptions(IndicesOptions.fromRequest(request, putMappingRequest.indicesOptions()));

        return channel -> client.admin().indices().putMapping(putMappingRequest, new RestToXContentListener<>(channel));
    }
}
