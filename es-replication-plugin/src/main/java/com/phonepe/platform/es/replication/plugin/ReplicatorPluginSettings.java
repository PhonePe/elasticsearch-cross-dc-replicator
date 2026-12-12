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

package com.phonepe.platform.es.replication.plugin;

import com.phonepe.platform.es.replicator.models.ClusterRole;
import lombok.experimental.UtilityClass;
import org.elasticsearch.common.settings.Setting;

import java.util.Arrays;
import java.util.List;

@UtilityClass
public final class ReplicatorPluginSettings {

    public static final Setting<Boolean> IS_REPLICATION_ENABLED =
            Setting.boolSetting("replication.enabled", false, Setting.Property.NodeScope);

    public static final Setting<Integer> REPLICATION_EXECUTOR_POOL_SIZE =
            Setting.intSetting("replication.executor.pool.size", 16, Setting.Property.NodeScope);

    public static final Setting<Integer> REPLICATION_EXECUTOR_QUEUE_SIZE =
            Setting.intSetting("replication.executor.queue.size", 100, Setting.Property.NodeScope);

    public static final Setting<Integer> GET_CHANGES_EXECUTOR_POOL_SIZE =
            Setting.intSetting("replication.executor.pool.get-changes.size", 16, Setting.Property.NodeScope);

    public static final Setting<Integer> GET_CHANGES_EXECUTOR_QUEUE_SIZE =
            Setting.intSetting("replication.executor.queue.get-changes.size", 100, Setting.Property.NodeScope);

    public static final Setting<Integer> FETCH_METADATA_EXECUTOR_POOL_SIZE =
            Setting.intSetting("replication.executor.pool.fetch-metadata.size", 16, Setting.Property.NodeScope);

    public static final Setting<Integer> FETCH_METADATA_EXECUTOR_QUEUE_SIZE =
            Setting.intSetting("replication.executor.queue.fetch-metadata.size", 100, Setting.Property.NodeScope);

    public static final Setting<Integer> LEASE_ACQUIRER_EXECUTOR_POOL_SIZE =
            Setting.intSetting("replication.executor.pool.lease-acquirer.size", 16, Setting.Property.NodeScope);

    public static final Setting<Integer> LEASE_ACQUIRER_EXECUTOR_QUEUE_SIZE =
            Setting.intSetting("replication.executor.queue.lease-acquirer.size", 100, Setting.Property.NodeScope);

    public static final Setting<Boolean> INDEX_REPLICATION_ENABLED =
            Setting.boolSetting("index.replication.enabled", false, Setting.Property.IndexScope, Setting.Property.Dynamic);

    public static final Setting<String> INDEX_REPLICATION_ROLE =
            Setting.simpleString("index.replication.role", ClusterRole.SOURCE.name(),
                    ReplicatorPluginSettings::validateReplicationRoleValue, Setting.Property.IndexScope, Setting.Property.Dynamic);

    private static void validateReplicationRoleValue(final String value) {
        try {
            ClusterRole.valueOf(value);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid cluster role: " + value +
                    ". Valid values are: " + Arrays.toString(ClusterRole.values()));
        }
    }

    public static final Setting<Integer> CONNECTOR_CONNECT_TIMEOUT_MS =
            Setting.intSetting("replication.connector.connect_timeout_ms", 5000,
                    Setting.Property.NodeScope, Setting.Property.Dynamic);

    public static final Setting<Integer> CONNECTOR_SOCKET_TIMEOUT_MS =
            Setting.intSetting("replication.connector.socket_timeout_ms", 30000,
                    Setting.Property.NodeScope, Setting.Property.Dynamic);

    public static final Setting<Integer> CONNECTOR_CONNECTION_REQUEST_TIMEOUT_MS =
            Setting.intSetting("replication.connector.connection_request_timeout_ms", 1000,
                    Setting.Property.NodeScope, Setting.Property.Dynamic);

    @SuppressWarnings("java:S1452") // Wildcard required by the Elasticsearch Plugin API contract
    public static List<Setting<?>> getSettings() {
        return Arrays.asList(
                REPLICATION_EXECUTOR_POOL_SIZE,
                REPLICATION_EXECUTOR_QUEUE_SIZE,
                GET_CHANGES_EXECUTOR_POOL_SIZE,
                GET_CHANGES_EXECUTOR_QUEUE_SIZE,
                FETCH_METADATA_EXECUTOR_POOL_SIZE,
                FETCH_METADATA_EXECUTOR_QUEUE_SIZE,
                LEASE_ACQUIRER_EXECUTOR_POOL_SIZE,
                LEASE_ACQUIRER_EXECUTOR_QUEUE_SIZE,
                IS_REPLICATION_ENABLED,
                INDEX_REPLICATION_ENABLED,
                INDEX_REPLICATION_ROLE,
                CONNECTOR_CONNECT_TIMEOUT_MS,
                CONNECTOR_SOCKET_TIMEOUT_MS,
                CONNECTOR_CONNECTION_REQUEST_TIMEOUT_MS);
    }
}
