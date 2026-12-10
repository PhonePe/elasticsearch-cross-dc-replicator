package com.phonepe.platform.es.replicator.contrib.zookeeper;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.NonNull;


@Builder
@Data
@AllArgsConstructor
@NoArgsConstructor
public class ZkConfig {
    @NonNull
    private String connectionString;

    @NonNull
    private String namespace;

    @Builder.Default
    private String helixClusterName = "helix";
}
