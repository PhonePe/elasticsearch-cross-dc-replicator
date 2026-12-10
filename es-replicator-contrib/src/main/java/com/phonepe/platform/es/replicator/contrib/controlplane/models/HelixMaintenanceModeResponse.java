package com.phonepe.platform.es.replicator.contrib.controlplane.models;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class HelixMaintenanceModeResponse {
    private boolean maintenanceMode;
    private String message;
}

