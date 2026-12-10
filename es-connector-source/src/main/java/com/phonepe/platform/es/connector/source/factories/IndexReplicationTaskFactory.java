package com.phonepe.platform.es.connector.source.factories;

import com.phonepe.platform.es.connector.source.models.IndexReplicateRequest;
import com.phonepe.platform.es.connector.source.tasks.IndexReplicationTask;

public interface IndexReplicationTaskFactory {
    IndexReplicationTask create(IndexReplicateRequest request);
}
