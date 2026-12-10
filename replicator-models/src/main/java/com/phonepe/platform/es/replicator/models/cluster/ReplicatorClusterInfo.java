package com.phonepe.platform.es.replicator.models.cluster;

import lombok.*;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class ReplicatorClusterInfo {

    @NonNull
    private String name;

    @NonNull
    private String clusterId;

    @NonNull
    private Role role;

    @NonNull
    private String instanceId;

    public enum Role {
        SOURCE_CONNECTOR,

        SINK_CONNECTOR
    }
}
