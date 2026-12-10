package com.phonepe.plaftorm.es.replicator.commons.job;

public enum PollingJobType {
    META_DATA,
    AUTO_FOLLOW,
    SHARD,
    RETENTION_LEASE_MONITOR,
    RETENTION_LEASE_RENEWAL,
    REPLICATION_LAG_MONITOR
}
