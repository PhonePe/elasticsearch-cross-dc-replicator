package com.phonepe.platform.es.connector.source.config;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import jakarta.validation.constraints.Min;


@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class LargeTranslogCleanupConfig {

    @Builder.Default
    private boolean enabled = false;

    @Builder.Default
    @Min(1)
    private int pollIntervalInSecs = 3600;
}
