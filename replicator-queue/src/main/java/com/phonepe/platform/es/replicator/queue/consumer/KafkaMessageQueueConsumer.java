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

package com.phonepe.platform.es.replicator.queue.consumer;

import com.phonepe.plaftorm.es.replicator.commons.queue.MessageQueueConsumer;
import com.phonepe.platform.es.replicator.queue.common.MessageDeserializer;
import com.phonepe.platform.es.replicator.queue.exceptions.KafkaConsumerConcurrentAccessException;
import com.phonepe.platform.es.replicator.queue.exceptions.KafkaConsumerCommitFailureException;
import com.phonepe.platform.es.replicator.queue.exceptions.KafkaConsumerStartException;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Vertx;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.kafka.client.consumer.KafkaConsumer;
import io.vertx.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.kafka.client.consumer.OffsetAndMetadata;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;

@Slf4j
public class KafkaMessageQueueConsumer<T> extends AbstractVerticle implements MessageQueueConsumer<T>  {
    private final KafkaConsumerConfig consumerConfig;

    private final Vertx vertxInstance;

    private final MessageDeserializer<T> messageDeserializer;

    private KafkaConsumer<String, T> consumer;

    private Consumer<T> messageHandler;

    // Required to only commit offsets that are assigned to this consumer
    // In case a partition is revoked and before the partitionRevokedHandler is invoked, and we try to commit offsets
    // of unassigned partitions, a Runtime Exception is thrown which will be caught and swallowed in the hope that the
    // partitionRevokedHandler will be eventually invoked and this set will be updated
    private final Set<TopicPartition> assignedPartitions;

    // Offsets that have been processed by the message handler
    private final Map<Integer, Long> offsetsHandled = new HashMap<>();

    // If the message handler throws an exception, this handler will be invoked
    private BiConsumer<T, Exception> exceptionHandler;
    private final AtomicReference<String> verticleDeploymentId = new AtomicReference<>(null);
    private final AtomicReference<Long> asyncCommitTimerID = new AtomicReference<>(null);

    public KafkaMessageQueueConsumer(final KafkaConsumerConfig consumerConfig,
                                     final Vertx vertx,
                                     final MessageDeserializer<T> messageDeserializer) {
        this.consumerConfig = consumerConfig;
        this.vertxInstance = vertx;
        this.messageDeserializer = messageDeserializer;
        assignedPartitions = new HashSet<>();
    }


    @Override
    public void start() {
        startKafkaConsumer();
        if (asyncCommitTimerID.get() == null) {
            synchronized (this) {
                if (asyncCommitTimerID.get() == null) {
                    long id = vertxInstance.setPeriodic(TimeUnit.SECONDS.toMillis(consumerConfig.getCommitIntervalInSeconds()),
                            x -> commitOffsets());
                    if (!asyncCommitTimerID.compareAndSet(null, id)) {
                        String message = String.format(
                                "Concurrent timers were created. Current value is %s, Expected value is null",
                                asyncCommitTimerID.get());
                        log.error(message);
                        throw new KafkaConsumerConcurrentAccessException(message);
                    }
                }
            }
        }
    }

    @Override
    public void startConsumer() {
        DeploymentOptions workerOpts = new DeploymentOptions()
                .setWorker(true)
                .setInstances(1)
                .setWorkerPoolSize(1);

        // to ensure thread safety and to avoid leaking verticles, use standard double locking idiom
        if (verticleDeploymentId.get() == null) {
            synchronized (this) {
                if (verticleDeploymentId.get() == null) {
                    vertxInstance.deployVerticle(this, workerOpts)
                            .onSuccess(deploymentId -> {
                                log.info("Kafka consumer listening to topic: {} started successfully on verticle: {}",
                                        consumerConfig.getTopic(), deploymentId);
                                if (!verticleDeploymentId.compareAndSet(null, deploymentId)) {
                                    String message = String.format(
                                            "Concurrent verticles were deployed. Current value is %s, Expected value is null",
                                            verticleDeploymentId.get());
                                    log.error(message);
                                    throw new KafkaConsumerConcurrentAccessException(message);
                                }
                            })
                            .onFailure(err -> {
                                log.error("Failed to start kafka consumer listening to topic: {}",
                                        consumerConfig.getTopic(), err);
                                throw new KafkaConsumerStartException(
                                        "Failed to start kafka consumer listening to topic: "
                                                + consumerConfig.getTopic(), err);
                            });
                }
            }
        }
    }

    @Override
    public void stopConsumer() {
        if (verticleDeploymentId.get() != null) {
            synchronized (this) {
                if (verticleDeploymentId.get() != null) {
                    String id = verticleDeploymentId.get();
                    log.info("Undeploying verticle: {}", id);
                    vertxInstance.undeploy(id);
                    if (!verticleDeploymentId.compareAndSet(id, null)) {
                        String message = String.format(
                                "Concurrent verticles were undeployed. Current value is %s, Expected value is %s",
                                verticleDeploymentId.get(), id);
                        log.error(message);
                        throw new KafkaConsumerConcurrentAccessException(message);
                    }
                }
            }
        }
    }

    private void startKafkaConsumer() {
        Map<String, String> properties = new HashMap<>();
        if (consumerConfig.getConsumerProperties() != null)
            properties.putAll(consumerConfig.getConsumerProperties());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, consumerConfig.getGroup());
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, consumerConfig.getBootstrapServers());

        consumer = KafkaConsumer.create(vertxInstance, properties, new StringDeserializer(),
                (s, bytes) -> messageDeserializer.deserialize(bytes)
        );

        consumer.handler(this::handle);

        consumer.partitionsAssignedHandler(partitions -> {
            log.debug("Partitions assigned: {}", partitions);
            assignedPartitions.addAll(partitions);
        });

        consumer.partitionsRevokedHandler(partitions -> {
            log.debug("Partitions revoked: {}", partitions);
            assignedPartitions.removeAll(partitions);
        });

        consumer.exceptionHandler(err -> log.error("Error ", err));

        consumer.subscribe(consumerConfig.getTopic())
                .andThen(result -> log.info("Subscribed successfully: {}", result.succeeded(), result.cause()));
    }

    @Override
    public void stop() {
        if (asyncCommitTimerID.get() != null) {
            long timerId = asyncCommitTimerID.get();
            log.info("Cancelling async commit timer {} for verticle {}", timerId, verticleDeploymentId.get());
            if (vertxInstance.cancelTimer(timerId) && !asyncCommitTimerID.compareAndSet(timerId, null)) {
                    log.error("Timers were concurrently cancelled. Current value is {}, Expected value is {}",
                            asyncCommitTimerID.get(), timerId);
            }
        }
        if (consumer != null) { // to ensure cases when the replicator is started in STOPPED state
            log.info("Stopping change queue consumer subscribed to topic: {}", consumerConfig.getTopic());
            consumer.unsubscribe(result -> {
                if (result.failed()) {
                    log.error("Failed to unsubscribe from topic: {}", consumerConfig.getTopic(), result.cause());
                }

                consumer.close()
                        .andThen(closeRes -> {
                            if (closeRes.failed()) {
                                log.error("Failed to shutdown the consumer ", closeRes.cause());
                            }

                            log.info("Consumer shutdown successfully listening to {}", consumerConfig.getTopic());
                        });
            });
        }
    }

    @Override
    public void registerHandler(final Consumer<T> messageHandler) {
        this.messageHandler = messageHandler;
    }

    @Override
    public void registerExceptionHandler(BiConsumer<T, Exception> exceptionHandler) {
        this.exceptionHandler = exceptionHandler;
    }

    private void handle(KafkaConsumerRecord<String, T> message) {
        if (messageHandler == null || exceptionHandler == null) {
            throw new IllegalStateException("MessageHandler and ExceptionHandler can't be null and needs to set");
        }
        try {
            messageHandler.accept(message.value());
            offsetsHandled.put(message.partition(), message.offset());
        } catch (Exception e) {
            // If the message handler throws an exception, pass to the exception handler
            // The message handler can internally perform a retry or throw an exception
            // e.g. TranslogChangesStreamProcessor has wrapped the handler inside a FailSafe retry wrapper
            // but MetadataMessagesStreamProcessor does not perform an internal retry and swallows the exception
            log.error("Error processing message {}", message, e);
            exceptionHandler.accept(message.value(), e);
        }
    }

    private void commitOffsets() {
        try {
            Map<TopicPartition, OffsetAndMetadata> toCommit = offsetsHandled.keySet()
                    .stream()
                    .map(partition -> new TopicPartition(consumerConfig.getTopic(), partition))
                    .filter(assignedPartitions::contains)
                    .collect(Collectors.toMap(topicPartition -> topicPartition, topicPartition -> new OffsetAndMetadata(
                            offsetsHandled.get(topicPartition.getPartition()) + 1, verticleDeploymentId.get())));

            consumer.commit(toCommit)
                    .onSuccess(result -> log.debug("Committed the offset successfully {} for {}", toCommit,
                            consumerConfig.getTopic()))
                    .onFailure(err -> {
                        log.error("Error while committing the offset {} for topic {}", toCommit,
                                consumerConfig.getTopic(), err);
                        throw new KafkaConsumerCommitFailureException("Error while committing the offset " + toCommit,
                                err);
                    });
        } catch (Exception ex) {
            log.error("Error while committing the offset", ex);
        }
    }

}
