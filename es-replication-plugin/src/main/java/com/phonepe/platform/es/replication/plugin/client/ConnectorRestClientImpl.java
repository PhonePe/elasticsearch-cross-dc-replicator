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

package com.phonepe.platform.es.replication.plugin.client;

import com.phonepe.platform.es.replication.plugin.exceptions.InvalidCallbackURLException;
import com.phonepe.platform.es.replication.plugin.settings.ConnectorTimeoutSettings;
import com.phonepe.platform.es.replication.plugin.utils.RestUtil;
import com.phonepe.platform.es.replicator.models.EsGetTranslogChangesResponse;
import lombok.extern.slf4j.Slf4j;
import org.apache.http.HttpHost;
import org.apache.http.HttpStatus;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.security.AccessController;
import java.security.PrivilegedActionException;
import java.security.PrivilegedExceptionAction;
import java.util.List;
import java.util.Map;

@Slf4j
public class ConnectorRestClientImpl implements ConnectorRestClient {

    private final ConnectorTimeoutSettings timeoutSettings;

    public ConnectorRestClientImpl(ConnectorTimeoutSettings timeoutSettings) {
        this.timeoutSettings = timeoutSettings;
        log.info("Initialized ConnectorRestClientImpl with dynamic timeout settings");
    }

    @Override
    public EsGetTranslogChangesResponse getTranslogChanges(final Map<String, List<String>> headers,
                                                           final String callbackUrl) throws IOException {

        if (callbackUrl == null || callbackUrl.isEmpty()) {
            throw new InvalidCallbackURLException("Callback URL cannot be null or empty");
        }

        final URI uri;
        try {
            uri = new URI(callbackUrl.trim());
        } catch (URISyntaxException e) {
            throw new InvalidCallbackURLException("Invalid callback URL syntax: " + callbackUrl, e);
        }

        final HttpHost targetHost = parseCallbackUrl(uri);
        final String endpoint = extractEndpoint(uri);

        try (CloseableHttpClient httpClient = buildHttpClient()) {
            final HttpGet httpGet = new HttpGet(endpoint);

            if (headers != null) {
                headers.forEach((key, values) -> {
                    if (key.startsWith(RestUtil.X_REPLICATION_HEADER_PREFIX) && values != null) {
                        final String strippedKey = key.substring(RestUtil.X_REPLICATION_HEADER_PREFIX.length());
                        values.forEach(value -> httpGet.addHeader(strippedKey, value));
                    }
                });
            }

            log.debug("Fetching large translog from {}", callbackUrl);

            try {
                return AccessController.doPrivileged((PrivilegedExceptionAction<EsGetTranslogChangesResponse>) () -> {
                    try (CloseableHttpResponse response = httpClient.execute(targetHost, httpGet)) {
                        int statusCode = response.getStatusLine().getStatusCode();

                        if (statusCode == HttpStatus.SC_OK) {
                            try (XContentParser parser = XContentType.JSON.xContent()
                                    .createParser(null, null, response.getEntity().getContent())) {
                                return EsGetTranslogChangesResponse.fromXContent(parser);
                            }
                        } else {
                            String errorBody = EntityUtils.toString(response.getEntity());
                            log.error("Failed to fetch translog. Status: {}, Error: {}", statusCode, errorBody);
                            throw new IOException("Failed to fetch large translog: " + statusCode + " - " + errorBody);
                        }
                    }
                });
            } catch (PrivilegedActionException e) {
                throw new IOException("Unexpected error during translog fetch", e.getCause());
            }
        }
    }

    private HttpHost parseCallbackUrl(URI uri) {
        String scheme = uri.getScheme();
        if (scheme == null || (!scheme.equals("http") && !scheme.equals("https"))) {
            throw new IllegalArgumentException("Callback URL must use http or https scheme");
        }
        String host = uri.getHost();
        if (host == null || host.isEmpty()) {
            throw new IllegalArgumentException("Callback URL must have a valid hostname");
        }
        int port = uri.getPort();
        if (port == -1) {
            port = "https".equals(scheme) ? 443 : 80;
        }
        log.debug("Parsed callback URL - scheme: {}, host: {}, port: {}", scheme, host, port);
        return new HttpHost(host, port, scheme);
    }

    private String extractEndpoint(URI uri) {
        String path = uri.getPath();
        if (path == null || path.isEmpty()) {
            path = "/";
        }
        String query = uri.getQuery();
        String endpoint = query != null && !query.isEmpty() ? path + "?" + query : path;

        log.debug("Extracted endpoint from callback URL: {}", endpoint);
        return endpoint;
    }

    protected CloseableHttpClient buildHttpClient() {
        final RequestConfig requestConfig = RequestConfig.custom()
                .setConnectTimeout(timeoutSettings.getConnectTimeoutMs().get())
                .setSocketTimeout(timeoutSettings.getSocketTimeoutMs().get())
                .setConnectionRequestTimeout(timeoutSettings.getConnectionRequestTimeoutMs().get())
                .build();

        var clientBuilder = HttpClients.custom()
                .setDefaultRequestConfig(requestConfig);
        return clientBuilder.build();
    }
}





