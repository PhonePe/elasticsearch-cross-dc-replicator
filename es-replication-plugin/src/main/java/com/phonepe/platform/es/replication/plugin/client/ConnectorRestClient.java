package com.phonepe.platform.es.replication.plugin.client;

import com.phonepe.platform.es.replicator.models.EsGetTranslogChangesResponse;
import java.io.IOException;
import java.util.List;
import java.util.Map;

public interface ConnectorRestClient {

    EsGetTranslogChangesResponse getTranslogChanges(Map<String, List<String>> headers, String callbackUrl) throws IOException;

}
