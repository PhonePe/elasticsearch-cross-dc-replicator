# Elasticsearch Replicator Alert Event Reference

This document lists the operational events emitted by the replication pipeline and suggests
which ones to alert on. Event names are values of the replicator's `EventType` enum
(`com.phonepe.platform.es.replicator.models.events.models.EventType`).

To receive events, register a listener on the connector's events publisher:
`SourceEventsPublisher.registerEventsListener(...)` on the source and
`SinkEventsPublisher.registerEventsListener(...)` on the sink. Each event arrives as a
`ReplicatorEvent` carrying the `eventType`, an event-specific `data` payload, the
`ReplicatorClusterInfo` of the emitting instance, and a timestamp.

## Alert policy

- The thresholds and severities below are **suggested starting points**. Tune them to your
  traffic, and let your alerting system define aggregation and deduplication of datapoints.
- Severity levels are relative: Sev 0 is the most urgent, Sev 2 the least.

| Sr. No. | Event name | Description | Suggested threshold | Suggested severity |
| ---: | --- | --- | --- | --- |
| 1 | `CREATE_INDEX_FAILURE` | Failure while creating a new index on the sink during replication. Replication for the affected index cannot proceed until the index is created successfully. | 5 datapoints in 5 mins | Sev 0 |
| 2 | `MAPPING_CREATE_FAILURE` | Failure while creating a new field mapping in the sink index. Documents requiring the missing mapping may not be indexable until the mapping is created. | 5 datapoints in 5 mins | Sev 0 |
| 3 | `SETTINGS_CHANGE_FAILURE` | Failure while propagating an index or cluster setting change to the sink. This indicates that metadata or configuration may be out of sync between the source and sink. | 5 datapoints in 5 mins | Sev 0 |
| 4 | `ALIAS_UPDATE_FAILURE` | Failure while creating, updating, or removing an index alias on the sink. Data keeps replicating, but clients that query the sink through aliases may see a different set of indices than on the source. | 5 datapoints in 5 mins | Sev 1 |
| 5 | `SHARD_LEASE_MONITORING_FAILED` | Repeated failure of the internal task that monitors a shard retention lease's health and status. Check `SHARD_LEASE_RENEWAL_FAILED` to determine whether lease renewal is continuing despite the monitoring failure. | 5 datapoints in 60 mins | Sev 1 |
| 6 | `STALE_SHARD_LEASE_DETECTED` | A shard retention lease has not been renewed or updated within the expected interval. This can indicate a failed primary shard or a problem with the node hosting it. | 5 datapoints in 60 mins | Sev 1 |
| 7 | `SHARD_LEASE_RENEWAL_FAILED` | An active primary shard failed to renew its retention lease, which is required to preserve the history of sequence numbers. The resulting stale lease is cleaned up after seven days. | 5 datapoints in 60 mins | Sev 0 |
| 8 | `MISSING_SHARD_LEASE_DETECTED` | A required shard retention lease could not be found, typically indicating a lease-creation failure. Replication of the affected shard may stop because the required history cannot be guaranteed. | 5 datapoints in 60 mins | Sev 0 |
| 9 | `INVALID_REPLICATION_TOKEN_DETECTED` | The token used by the sink connector to fetch large translogs was rejected or found to be invalid. Investigate configuration, token integrity, and possible unauthorized access. | 5 datapoints in 10 mins | Sev 0 |
| 10 | `LARGE_TRANSLOG_DETECTED` | The source translog exceeded the configured operational threshold. Replication switches to a pull-based mechanism, and repeated events can increase replication lag. | 10 datapoints in 24 hours | Sev 2 |
| 11 | `LARGE_TRANSLOG_STORE_FAILED` | The source failed to store an oversized translog batch in the large-translog index for pull-based replication. The shard cannot advance past that batch until a later attempt succeeds, so its replication lag grows. | 3 datapoints in 10 mins | Sev 0 |
| 12 | `AUTO_FOLLOW_FAILURE` | Failure in the automated index-monitoring workflow responsible for shard allocation and deallocation. If it persists, multiple connector nodes may poll the same shard. | 5 datapoints in 5 mins | Sev 0 |
| 13 | `SHARD_CHANGES_POLLED_FAILURE` | Repeated failure while polling a primary shard for new operations. The follower cannot obtain the latest changes for the affected shard. | 4 datapoints in 5 mins | Sev 0 |
| 14 | `MESSAGE_APPLY_EXCEPTION` | An exception occurred while applying a replicated operation, such as a document write, update, or delete. This may leave source and sink data inconsistent. | 5 datapoints in 5 mins | Sev 0 |
| 15 | `REPLICATION_LAG_DETECTED` | Fired by the sink's replication lag monitor for an index when at least one of its shards has not reached a source position within `maxReplicationDelayMillis` of that position being observed. The event reports the number of lagging shards and the largest observed delay. | 3 consecutive datapoints | Sev 0 |
| 16 | `REPLICATION_LAG_MONITOR_FAILED` | The replication lag monitor could not compute lag, for example because source or sink checkpoints could not be read. While it keeps failing, replication lag is not being checked. | 5 datapoints in 15 mins | Sev 1 |
| 17 | `LARGE_TRANSLOG_CLEANUP_FAILED` | A scheduled cleanup failed while deleting stored large-translog documents older than the configured retention period. The job retries on its next scheduled run; repeated failures can allow cleanup storage to grow. | 3 datapoints in 5 hours | Sev 2 |
| 18 | `HELIX_DISCREPANCY_CHECK_FAILED` | The periodic check that compares Helix `IdealState` with `ExternalView` could not complete. The system cannot verify whether desired shard assignments are reflected in the current external view. | 3 datapoints in 10 mins | Sev 0 |
| 19 | `HELIX_QUORUM_NOT_MET` | The number of live Helix instances is below the configured minimum quorum. Assignment lookup is skipped or returns no assignments until sufficient instances are available. | 5 datapoints in 2 hours | Sev 0 |
| 20 | `HELIX_IDEAL_EXTERNAL_VIEW_DISCREPANCY` | The discrepancy check found one or more partitions present in Helix `IdealState` but missing from `ExternalView`. Desired shard assignments are not reflected in the observed state and may require investigation. | 5 datapoints in 15 mins | Sev 1 |
| 21 | `HELIX_OFFLINE_INSTANCES_PURGE_FAILED` | The Helix leader failed to purge instances that have remained offline beyond the configured age. Stale instance records may remain and interfere with control-plane operations. | 2 datapoints in 5 hours | Sev 2 |
| 22 | `HELIX_EXTERNAL_VIEW_READ_FAILED` | The connector could not read Helix `ExternalView` while determining shard assignments for a worker. The lookup returns no assignments, which can pause or disrupt replication scheduling. | 5 datapoints in 5 mins | Sev 0 |
| 23 | `TRANSLOG_REPLAY_RETRY_ATTEMPTED` | A translog replay returned an unsuccessful result and the processor initiated a retry according to its retry policy. A high frequency of these events indicates persistent sink-side application failures and can delay replication. | 20 datapoints in 5 mins | Sev 0 |
