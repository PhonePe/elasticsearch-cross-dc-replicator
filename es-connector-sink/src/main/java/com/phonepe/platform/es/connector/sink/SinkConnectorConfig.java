package com.phonepe.platform.es.connector.sink;

import com.phonepe.platform.es.connector.sink.config.IndexCreationCommandConfig;
import com.phonepe.platform.es.connector.sink.config.ReplicationLagMonitorTaskConfig;
import com.phonepe.platform.es.connector.sink.config.TranslogChangesStreamProcessorConfig;
import lombok.*;

import javax.validation.Valid;
import javax.validation.constraints.NotNull;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class SinkConnectorConfig {

    @Builder.Default
    int noOfTranslogStreamProcessors = 1;

    @Builder.Default
    String largeTranslogIndexName = ".replication.large.translogs";

    @NonNull
    @NotNull
    @Valid
    TranslogChangesStreamProcessorConfig translogChangesStreamProcessorConfig;

    @NonNull
    @NotNull
    @Valid
    IndexCreationCommandConfig indexCreationCommandConfig;

    @NonNull
    @NotNull
    @Valid
    ReplicationLagMonitorTaskConfig replicationLagMonitorTaskConfig;
}
