package com.phonepe.platform.es.connector.sink.config;

import com.phonepe.plaftorm.es.replicator.commons.config.IndexPatternFilterConfig;
import com.phonepe.plaftorm.es.replicator.commons.strategy.PollConfig;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;

import javax.validation.Valid;
import javax.validation.constraints.Min;
import javax.validation.constraints.NotNull;

@Data
@EqualsAndHashCode(callSuper = true)
@NoArgsConstructor
@SuperBuilder
public class ReplicationLagMonitorTaskConfig extends IndexPatternFilterConfig {


    @NotNull
    @Valid
    private PollConfig pollConfig;

    @Min(value = 1000, message = "maxReplicationDelayMillis must be at least 1 second")
    private long maxReplicationDelayMillis;
}
