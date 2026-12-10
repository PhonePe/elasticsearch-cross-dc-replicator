package com.phonepe.platform.es.connector.source;

import lombok.experimental.UtilityClass;

@UtilityClass
public class InjectionKeys {

    public static final String SHARD_REPL_TASK_POLL_CONFIG_NAME = "ShardReplicationTask";

    public static final String METADATA_POLL_CONFIG_NAME = "MetadataPollingTask";

    public static final String METADATA_POLLER_TASK_LEADER_ELECTOR = "MetadataPollerTaskLeaderElector";
}
