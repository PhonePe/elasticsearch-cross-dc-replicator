package com.phonepe.platform.es.replication.plugin.settings;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.common.settings.Settings;
import java.util.concurrent.atomic.AtomicInteger;
import static com.phonepe.platform.es.replication.plugin.ReplicatorPluginSettings.*;

@Slf4j
public class ConnectorTimeoutSettings {

    @Getter
    private final AtomicInteger connectTimeoutMs;

    @Getter
    private final AtomicInteger socketTimeoutMs;

    @Getter
    private final AtomicInteger connectionRequestTimeoutMs;

    public ConnectorTimeoutSettings(Settings settings) {
        this.connectTimeoutMs = new AtomicInteger(CONNECTOR_CONNECT_TIMEOUT_MS.get(settings));
        this.socketTimeoutMs = new AtomicInteger(CONNECTOR_SOCKET_TIMEOUT_MS.get(settings));
        this.connectionRequestTimeoutMs = new AtomicInteger(CONNECTOR_CONNECTION_REQUEST_TIMEOUT_MS.get(settings));

        log.info("Initialized ConnectorTimeoutSettings - connectTimeout: {}ms, socketTimeout: {}ms, connectionRequestTimeout: {}ms",
                this.connectTimeoutMs.get(), this.socketTimeoutMs.get(), this.connectionRequestTimeoutMs.get());
    }

    public void updateConnectTimeout(int timeoutMs) {
        int oldValue = this.connectTimeoutMs.getAndSet(timeoutMs);
        log.info("Updated connector connect timeout from {}ms to {}ms", oldValue, timeoutMs);
    }

    public void updateSocketTimeout(int timeoutMs) {
        int oldValue = this.socketTimeoutMs.getAndSet(timeoutMs);
        log.info("Updated connector socket timeout from {}ms to {}ms", oldValue, timeoutMs);
    }

    public void updateConnectionRequestTimeout(int timeoutMs) {
        int oldValue = this.connectionRequestTimeoutMs.getAndSet(timeoutMs);
        log.info("Updated connector connection request timeout from {}ms to {}ms", oldValue, timeoutMs);
    }
}

