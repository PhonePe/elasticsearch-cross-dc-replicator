/*
 *  Copyright (c) 2024 Original Author(s), PhonePe India Pvt. Ltd.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package com.phonepe.platform.es.replicator.queue.producer;

import com.phonepe.plaftorm.es.replicator.commons.queue.MessageQueue;
import com.phonepe.plaftorm.es.replicator.commons.queue.QueueType;
import com.phonepe.plaftorm.es.replicator.commons.queue.WriteResult;
import com.phonepe.platform.es.replicator.queue.common.MessageSerializer;
import com.phonepe.platform.es.replicator.queue.common.MessageToPartitionKeyMapper;
import com.phonepe.platform.es.replicator.queue.exceptions.TopicRetentionNotFoundException;
import com.phonepe.platform.es.replicator.queue.exceptions.TopicRetentionResolutionException;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.kafka.client.producer.KafkaProducer;
import io.vertx.kafka.client.producer.KafkaProducerRecord;
import io.vertx.kafka.client.producer.RecordMetadata;
import io.vertx.kafka.client.producer.impl.KafkaProducerRecordImpl;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import lombok.val;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.checkerframework.checker.nullness.qual.Nullable;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

@Slf4j
public class KafkaMessageQueue<T> implements MessageQueue<T> {
    private final KafkaProducer<String, T> producer;

    private final MessageToPartitionKeyMapper<T> messageToPartitionKeyMapper;

    private final KafkaProducerConfig producerConfig;

    public KafkaMessageQueue(final Vertx vertx,
                             final KafkaProducerConfig producerConfig,
                             @NonNull final MessageSerializer<T> messageSerializer,
                             @Nullable final MessageToPartitionKeyMapper<T> messageToPartitionKeyMapper) {
        this.producerConfig = producerConfig;

        final Map<String, String> config = new HashMap<>();
        config.put("bootstrap.servers", producerConfig.getBootstrapServers());
        if (producerConfig.getProperties() != null) {
            config.putAll(producerConfig.getProperties());
        }

        this.producer = KafkaProducer.createShared(vertx, producerConfig.getTopicName(), config,
                new StringSerializer(),
                (topic, message) -> messageSerializer.serialize(message));
        this.messageToPartitionKeyMapper = messageToPartitionKeyMapper;
    }

    @Override
    public QueueType type() {
        return QueueType.KAFKA;
    }

    @Override
    public long getRetentionMs() {
        final String topicName = producerConfig.getTopicName();
        final ConfigEntry retentionEntry = describeTopicConfig(topicName).get(TopicConfig.RETENTION_MS_CONFIG);
        if (retentionEntry == null || retentionEntry.value() == null) {
            throw new TopicRetentionNotFoundException("retentionMs not found for Kafka Topic " + topicName);
        }
        final long retentionMs = Long.parseLong(retentionEntry.value());
        log.info("Resolved retention.ms={} for Kafka topic: {}", retentionMs, topicName);
        return retentionMs;
    }

    private Config describeTopicConfig(final String topicName) {
        final Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, producerConfig.getBootstrapServers());
        final ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topicName);
        try (AdminClient adminClient = AdminClient.create(props)) {
            final Config topicConfig = adminClient.describeConfigs(Collections.singleton(resource)).all().get().get(resource);
            if (topicConfig == null) {
                throw new TopicRetentionResolutionException("No config for topic " + topicName);
            }
            return topicConfig;
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TopicRetentionResolutionException("Interrupted while fetching topic config", e);
        } catch (final ExecutionException e) {
            throw new TopicRetentionResolutionException("Exception occured while fetching topic config", e);
        }
    }

    @Override
    public WriteResult write(final T message, String trackingContext) throws Exception {
        return writeBatch(Collections.singletonList(message), trackingContext);
    }

    @Override
    public WriteResult writeBatch(final List<T> messages, String trackingContext) throws Exception {
         try {
            List<Future<RecordMetadata>> sendFutures =  messages.stream().map(event -> {
                KafkaProducerRecord<String, T> rec = messageToPartitionKeyMapper == null
                        ? new KafkaProducerRecordImpl<>(producerConfig.getTopicName(), event)
                        : new KafkaProducerRecordImpl<>(
                        producerConfig.getTopicName(),
                        messageToPartitionKeyMapper.toPartitionKey(event),
                        event);
                return producer.send(rec).onComplete(x -> {
                    if (x.failed()) {
                        log.error("[{}] -> Error sending message", trackingContext, x.cause());
                    }
                });
            }).collect(Collectors.toList());

            producer.flush();
            val res = waitForSendCompletion(sendFutures);
            res.forEach(recordMetadata -> log.info("[{}]: Send completed successfully: {}",
                    trackingContext,
                    recordMetadata.toJson()));
            return flushSync();
        } catch (CompletionException e) {
            log.error("Error publishing record ", e);
            return WriteResult.builder()
                    .success(false)
                    .throwable(e.getCause())
                    .build();
        } catch (InterruptedException e) {
             Thread.currentThread().interrupt();
             return buildExceptionWriteResult(e);
         } catch (Exception e) {
            return buildExceptionWriteResult(e);
        }
    }

    private WriteResult buildExceptionWriteResult(final Exception e) {
        log.error("Error publishing record ", e);
        return WriteResult.builder()
                .success(false)
                .throwable(e)
                .build();
    }

    private static List<RecordMetadata> waitForSendCompletion(List<Future<RecordMetadata>> sendFutures) {
        val compositeFuture = Future.join(sendFutures);

        CompletableFuture<List<RecordMetadata>> sendCompletion = new CompletableFuture<>();
        compositeFuture.onSuccess(future -> sendCompletion.complete(future.list()))
                .onFailure(sendCompletion::completeExceptionally);

        return sendCompletion.join();
    }

    private WriteResult flushSync() throws InterruptedException, ExecutionException {
        CompletableFuture<WriteResult> future = new CompletableFuture<>();

        producer.flush(result -> {
            if (result.succeeded()) {
                future.complete(WriteResult.builder()
                        .success(true)
                        .build());
            } else {
                future.complete(WriteResult.builder()
                        .success(false)
                        .throwable(result.cause())
                        .build());
            }
        });

        return future.get();
    }

    @Override
    public void close() {
        producer.close();
    }
}
