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

import com.phonepe.platform.es.replication.plugin.settings.ConnectorTimeoutSettings;
import com.phonepe.platform.es.replicator.models.EsGetTranslogChangesResponse;
import org.apache.http.HttpEntity;
import org.apache.http.HttpHost;
import org.apache.http.HttpStatus;
import org.apache.http.StatusLine;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.impl.client.CloseableHttpClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class ConnectorRestClientImplTest {

    @Mock
    private ConnectorTimeoutSettings timeoutSettings;
    @Mock
    private CloseableHttpClient httpClient;
    @Mock
    private CloseableHttpResponse httpResponse;
    @Mock
    private StatusLine statusLine;
    @Mock
    private HttpEntity httpEntity;

    private ConnectorRestClientImpl connectorRestClient;

    @BeforeEach
    void setUp() {
        lenient().when(timeoutSettings.getConnectTimeoutMs()).thenReturn(new AtomicInteger(5000));
        lenient().when(timeoutSettings.getSocketTimeoutMs()).thenReturn(new AtomicInteger(30000));
        lenient().when(timeoutSettings.getConnectionRequestTimeoutMs()).thenReturn(new AtomicInteger(1000));

        connectorRestClient = new ConnectorRestClientImpl(timeoutSettings) {
            @Override
            protected CloseableHttpClient buildHttpClient() {
                return httpClient;
            }
        };
    }

    @ParameterizedTest
    @MethodSource("provideValidUrls")
    void testParseCallbackUrl_CorrectlyConfiguresHttpHost(String url, String expectedScheme, String expectedHost, int expectedPort) throws IOException {
        setupMockResponse(HttpStatus.SC_OK, "{}");

        connectorRestClient.getTranslogChanges(Collections.emptyMap(), url);

        ArgumentCaptor<HttpHost> hostCaptor = ArgumentCaptor.forClass(HttpHost.class);
        verify(httpClient).execute(hostCaptor.capture(), any(HttpGet.class));

        HttpHost actualHost = hostCaptor.getValue();
        assertEquals(expectedScheme, actualHost.getSchemeName());
        assertEquals(expectedHost, actualHost.getHostName());
        assertEquals(expectedPort, actualHost.getPort());
    }

    private static Stream<Arguments> provideValidUrls() {
        return Stream.of(
                Arguments.of("http://localhost:9200/path", "http", "localhost", 9200),
                Arguments.of("https://example.com:9200/path", "https", "example.com", 9200),
                Arguments.of("http://example.com/path", "http", "example.com", 80),
                Arguments.of("https://example.com/path", "https", "example.com", 443),
                Arguments.of("http://192.168.1.1:8080/endpoint", "http", "192.168.1.1", 8080)
        );
    }

    @ParameterizedTest
    @MethodSource("provideUrlsWithEndpoints")
    void testExtractEndpoint_CorrectlyConfiguresHttpGetUri(String url, String expectedEndpoint) throws IOException {
        setupMockResponse(HttpStatus.SC_OK, "{}");

        connectorRestClient.getTranslogChanges(Collections.emptyMap(), url);

        ArgumentCaptor<HttpGet> getCaptor = ArgumentCaptor.forClass(HttpGet.class);
        verify(httpClient).execute(any(HttpHost.class), getCaptor.capture());

        HttpGet actualGet = getCaptor.getValue();
        assertEquals(expectedEndpoint, actualGet.getURI().toString());
    }

    private static Stream<Arguments> provideUrlsWithEndpoints() {
        return Stream.of(
                Arguments.of("http://localhost:9200/path/to/resource", "/path/to/resource"),
                Arguments.of("http://localhost:9200/", "/"),
                Arguments.of("http://localhost:9200/path?query=value", "/path?query=value"),
                Arguments.of("http://localhost:9200/path?q1=v1&q2=v2", "/path?q1=v1&q2=v2"),
                Arguments.of("http://localhost:9200", "/")
        );
    }

    @Test
    void testHeaderFiltering_OnlyIncludesReplicationHeadersWithPrefixStripped() throws IOException {
        Map<String, List<String>> headers = new HashMap<>();
        headers.put("X-Replication-Token", List.of("secret"));
        headers.put("Content-Type", List.of("application/json"));
        headers.put("Authorization", List.of("Bearer xyz"));

        setupMockResponse(HttpStatus.SC_OK, "{}");

        connectorRestClient.getTranslogChanges(headers, "http://localhost:9200/cb");

        ArgumentCaptor<HttpGet> getCaptor = ArgumentCaptor.forClass(HttpGet.class);
        verify(httpClient).execute(any(HttpHost.class), getCaptor.capture());
        HttpGet get = getCaptor.getValue();

        // Prefix "X-Replication-" is stripped — forwarded as "Token"
        assertNotNull(get.getFirstHeader("Token"));
        assertEquals("secret", get.getFirstHeader("Token").getValue());

        // Full original header name should NOT be present
        assertNull(get.getFirstHeader("X-Replication-Token"));
        assertNull(get.getFirstHeader("Authorization"));
        assertNull(get.getFirstHeader("Content-Type"));
    }

    @Test
    void testGetTranslogChanges_Success() throws IOException {
        setupMockResponse(HttpStatus.SC_OK, "{\"changes\": []}");

        EsGetTranslogChangesResponse response = connectorRestClient.getTranslogChanges(
                Collections.emptyMap(), "http://localhost:9200/cb");

        assertNotNull(response);
    }

    private void setupMockResponse(int statusCode, String body) throws IOException {
        lenient().when(httpClient.execute(any(HttpHost.class), any(HttpGet.class))).thenReturn(httpResponse);
        lenient().when(httpResponse.getStatusLine()).thenReturn(statusLine);
        lenient().when(statusLine.getStatusCode()).thenReturn(statusCode);
        if (body != null) {
            lenient().when(httpResponse.getEntity()).thenReturn(httpEntity);
            lenient().when(httpEntity.getContent()).thenReturn(new ByteArrayInputStream(body.getBytes(StandardCharsets.UTF_8)));
        }
    }
}
