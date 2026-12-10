package com.phonepe.platform.es.replicator.contrib.controlplane.models;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.util.List;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class HelixResourceState {

    private String resourceName;
    private List<HelixPartitionState> partitions;
}

