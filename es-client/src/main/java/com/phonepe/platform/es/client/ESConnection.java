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

import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.phonepe.plaftorm.es.replicator.commons.EsClientConfiguration;
import com.phonepe.platform.es.client.exception.InvalidHostException;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestClientBuilder;

import java.net.InetAddress;
import java.net.UnknownHostException;


@Slf4j
@Singleton
public class ESConnection {
    @Getter
    private final EsClientConfiguration configuration;

    @Inject
    public ESConnection(EsClientConfiguration configuration) {
        this.configuration = configuration;
    }

    public RestClientBuilder createRestClientBuilder() {

        if (configuration.getUserName() == null && configuration.getPassword() == null) {
            return RestClient.builder(getHttpHosts(configuration));
        }

        if (configuration.getUserName() == null || configuration.getPassword() == null) {
            throw new IllegalArgumentException("Username and password must be provided together");
        }

        final CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
        credentialsProvider.setCredentials(AuthScope.ANY,
                new UsernamePasswordCredentials(configuration.getUserName(), configuration.getPassword()));

        return RestClient.builder(getHttpHosts(configuration))
                .setHttpClientConfigCallback(httpClientBuilder ->
                        httpClientBuilder.setDefaultCredentialsProvider(credentialsProvider)
                );
    }

    private HttpHost[] getHttpHosts(EsClientConfiguration configuration) {
        return this.configuration.getHosts().stream()
                .map((String host) -> httpHost(host, configuration.getPort()))
                .toArray(HttpHost[]::new);
    }

    private HttpHost httpHost(String host, int port) {
        return new HttpHost(getHostByName(host), port, getScheme(configuration.isSecure()));
    }

    private InetAddress getHostByName(String host) {
        try {
            return InetAddress.getByName(host);
        } catch (UnknownHostException e) {
            log.error("Failed resolving host {} ", host);
            throw new InvalidHostException("UnknownHost, please provide correct host names");
        }
    }

    private String getScheme(boolean secure) {
        return secure ? "https" : "http";
    }


}
