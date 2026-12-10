package com.phonepe.platform.es.connector.source.controlplane;

import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import com.phonepe.platform.es.replicator.models.ShardId;
import lombok.NonNull;

import java.util.List;
import java.util.Set;

public interface IndexResourceRegistry {

    boolean updateHelixResources(@NonNull final List<EsIndexMetadata> esIndexMetadata);

    Set<ShardId> getAssignedShardIds();
}

