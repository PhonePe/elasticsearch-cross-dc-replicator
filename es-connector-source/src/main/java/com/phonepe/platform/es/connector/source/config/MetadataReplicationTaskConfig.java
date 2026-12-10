package com.phonepe.platform.es.connector.source.config;

import com.phonepe.plaftorm.es.replicator.commons.strategy.PollConfig;
import jakarta.validation.Valid;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class MetadataReplicationTaskConfig {

    @Valid
    private PollConfig pollConfig;

    @Builder.Default
    private int fullMetadataPushIntervalInSeconds = 60;

    @Builder.Default
    private int jitterMaxIntervalInSeconds = 60;
}
