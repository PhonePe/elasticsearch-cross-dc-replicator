package com.phonepe.platform.es.connector.source.config;

import com.phonepe.plaftorm.es.replicator.commons.strategy.PollConfig;
import jakarta.validation.Valid;
import lombok.*;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class AutoFollowTaskConfig {
    @Valid
    @NonNull
    private PollConfig pollConfig;
}
