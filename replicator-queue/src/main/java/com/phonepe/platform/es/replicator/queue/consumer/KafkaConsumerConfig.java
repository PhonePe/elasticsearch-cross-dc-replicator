package com.phonepe.platform.es.replicator.queue.consumer;

import java.util.Map;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

@Value
@Builder
@AllArgsConstructor
@Jacksonized
public class KafkaConsumerConfig {
    Map<String, String> consumerProperties;

    String topic;
    String group;
    String bootstrapServers;

    @Builder.Default
    int commitIntervalInSeconds = 30;
}
