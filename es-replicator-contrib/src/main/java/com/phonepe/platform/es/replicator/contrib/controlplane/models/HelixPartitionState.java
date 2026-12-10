package com.phonepe.platform.es.replicator.contrib.controlplane.models;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class HelixPartitionState {

    private String partitionName;
    private String instanceName;
}
