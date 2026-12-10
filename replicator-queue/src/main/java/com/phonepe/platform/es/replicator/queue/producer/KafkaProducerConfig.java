package com.phonepe.platform.es.replicator.queue.producer;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

import java.util.Map;

@Value
@Builder
@AllArgsConstructor
@Jacksonized
public class KafkaProducerConfig {
    String bootstrapServers;

    String topicName;

    Map<String, String> properties;
}
