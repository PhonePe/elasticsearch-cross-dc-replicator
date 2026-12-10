package com.phonepe.platform.es.connector.source.models;

import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import com.phonepe.platform.es.replicator.models.ShardId;
import lombok.Builder;
import lombok.Value;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import java.util.Collections;
import java.util.Set;

@Value
@Builder
public class IndexReplicateRequest {
    @NotNull
    String currentNodeId;

    @NotNull
    @Valid
    EsIndexMetadata indexMetadata;

    @Builder.Default
    Set<ShardId> assignedShardIds = Collections.emptySet();
}
