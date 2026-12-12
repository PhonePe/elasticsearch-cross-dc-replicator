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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import com.google.common.collect.ImmutableMap;
import com.phonepe.plaftorm.es.replicator.commons.queue.MessageQueue;
import com.phonepe.plaftorm.es.replicator.commons.queue.QueueType;
import com.phonepe.platform.es.replicator.queue.common.MessageSerializer;
import com.phonepe.platform.es.replicator.queue.exceptions.TopicRetentionNotFoundException;
import com.phonepe.platform.es.replicator.queue.exceptions.TopicRetentionResolutionException;
import io.vertx.core.Vertx;
import lombok.NonNull;
import lombok.val;
import org.apache.commons.lang3.RandomUtils;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

class KafkaMessageQueueTest {
    private static ConfluentKafkaContainer kafka;
    private static AdminClient adminClient;
    private static final String TOPIC_NAME = "es_change_logs_local_9200";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final long RETENTION_MS = 604800000L; // 7 days


    @BeforeAll
    static void setup() {
        final Logger logger = (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
        logger.setLevel(Level.INFO);

        kafka = new ConfluentKafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.4.0"))
                .waitingFor(Wait.forListeningPort().withStartupTimeout(Duration.ofMinutes(2)));
        kafka.start();
        adminClient = AdminClient.create(
                Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers())
        );
        awaitBrokerReady();
        createTopics();
    }

    // The container's port can be listening before the KRaft broker is actually serving
    // metadata, and the CI Docker host cannot return container logs (so log-based readiness
    // waits time out). Poll the broker via the AdminClient until it responds, making startup
    // readiness deterministic regardless of log availability or port-vs-broker timing.
    static void awaitBrokerReady() {
        final long deadline = System.nanoTime() + Duration.ofMinutes(2).toNanos();
        Exception last = null;
        while (System.nanoTime() < deadline) {
            try {
                adminClient.describeCluster().nodes().get(10, TimeUnit.SECONDS);
                return;
            } catch (Exception e) {
                last = e;
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(ie);
                }
            }
        }
        throw new RuntimeException("Kafka broker did not become ready in time", last);
    }

    @AfterAll
    static void teardown() {
        if (adminClient != null) {
            adminClient.close();
        }
        if (kafka != null) {
            kafka.stop();
        }
    }

    static void createTopics() {
        short rf = 1;
        Collection<NewTopic> topics = List.of(
                new NewTopic("test", 2, rf)
        );
        try {
            adminClient.createTopics(topics).all().get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    void testType_ReturnsKafkaQueueType() {
        Vertx vertx = Vertx.vertx();
        KafkaMessageQueue<String> queue = new KafkaMessageQueue<>(vertx, defaultConfig(512), getMessageSerializer(), null);

        Assertions.assertEquals(QueueType.KAFKA, queue.type());
    }

    @Test
    void testClose_DoesNotThrow() {
        Vertx vertx = Vertx.vertx();
        KafkaMessageQueue<String> queue = new KafkaMessageQueue<>(vertx, defaultConfig(512), getMessageSerializer(), null);

        Assertions.assertDoesNotThrow(queue::close);
    }

    @Test
    void testWriteBatch_EmptyList_ReturnsSuccess() throws Exception {
        Vertx vertx = Vertx.vertx();
        KafkaMessageQueue<String> queue = new KafkaMessageQueue<>(vertx, defaultConfig(512), getMessageSerializer(), null);

        val result = queue.writeBatch(List.of(), "empty-batch");

        Assertions.assertTrue(result.isSuccess(), "Empty batch should succeed");
    }

    @Test
    void testWrite_SingleMessage_DelegatesToWriteBatch() throws Exception {
        Vertx vertx = Vertx.vertx();
        KafkaMessageQueue<String> queue = new KafkaMessageQueue<>(vertx, defaultConfig(512), getMessageSerializer(), message -> "partition-key");

        val result = queue.write("hello", "single-write");

        Assertions.assertTrue(result.isSuccess(), "Single write should succeed");
    }

    @Test
    void testWriteBatch_WithNullPartitionKeyMapper_UsesNoKeyPath() throws Exception {
        Vertx vertx = Vertx.vertx();
        KafkaMessageQueue<String> queue = new KafkaMessageQueue<>(vertx, defaultConfig(512), getMessageSerializer(), null);

        val result = queue.writeBatch(List.of("msg1", "msg2"), "no-key-mapper");

        Assertions.assertTrue(result.isSuccess(), "Batch with null partition mapper should succeed");
    }

    @Test
    void testWriteBatch_WithPartitionKey_UsesKeyPath() throws Exception {
        Vertx vertx = Vertx.vertx();
        KafkaMessageQueue<String> queue = new KafkaMessageQueue<>(vertx, defaultConfig(512), getMessageSerializer(), message -> message.toUpperCase());

        val result = queue.writeBatch(List.of("alpha", "beta"), "with-partition-key");

        Assertions.assertTrue(result.isSuccess());
    }

    @Test
    void testConstructor_CustomPropertiesMerged() throws Exception {
        Vertx vertx = Vertx.vertx();
        KafkaProducerConfig config = KafkaProducerConfig.builder()
                .bootstrapServers(kafka.getBootstrapServers())
                .topicName("test")
                .properties(ImmutableMap.of(
                        ProducerConfig.MAX_REQUEST_SIZE_CONFIG, "512",
                        ProducerConfig.LINGER_MS_CONFIG, "0"
                ))
                .build();

        KafkaMessageQueue<String> queue = new KafkaMessageQueue<>(vertx, config, getMessageSerializer(), null);

        val result = queue.writeBatch(List.of("custom-props-msg"), "custom-props");

        Assertions.assertTrue(result.isSuccess());
    }

    @Test
    void testConstructor_NullProperties_DoesNotThrow() throws Exception {
        Vertx vertx = Vertx.vertx();
        KafkaProducerConfig config = KafkaProducerConfig.builder()
                .bootstrapServers(kafka.getBootstrapServers())
                .topicName("test")
                .properties(null)
                .build();

        KafkaMessageQueue<String> queue = new KafkaMessageQueue<>(vertx, config, getMessageSerializer(), null);

        val result = queue.writeBatch(List.of("null-props-msg"), "null-props");

        Assertions.assertTrue(result.isSuccess());
    }

    @Test
    void testSuccessfulWrite() throws Exception {
        Vertx vertx  = Vertx.vertx();
        KafkaProducerConfig producerConfig = defaultConfig(512);

        KafkaMessageQueue<String> queue = new KafkaMessageQueue<>(
                vertx,
                producerConfig,
                getMessageSerializer(),
                message -> null
        );

        val result = queue.writeBatch(List.of("m1", "m2"), "index-1");
        Assertions.assertTrue(result.isSuccess());
    }

    @Test
    void testWriteFailsIfMessageIsLargeWithSingletonMessage() throws Exception {
        Vertx vertx  = Vertx.vertx();
        KafkaProducerConfig producerConfig = defaultConfig(1024);

        KafkaMessageQueue<String> queue = new KafkaMessageQueue<>(
                vertx,
                producerConfig,
                getMessageSerializer(),
                message -> null
        );

        val result = queue.writeBatch(List.of(new String(RandomUtils.nextBytes(2025))), "index-1");
        Assertions.assertFalse(result.isSuccess());
    }

    @Test
    void testWriteFailsIfMessageIsLargeWithBatchOfMessages() throws Exception {
        Vertx vertx  = Vertx.vertx();
        KafkaProducerConfig producerConfig = defaultConfig(512);

        KafkaMessageQueue<String> queue = new KafkaMessageQueue<>(
                vertx,
                producerConfig,
                getMessageSerializer(),
                message -> null
        );

        val result = queue.writeBatch(List.of("a", new String(RandomUtils.nextBytes(1024))), "index-1");
        Assertions.assertFalse(result.isSuccess());
        Assertions.assertInstanceOf(RecordTooLargeException.class, result.getThrowable());
    }

    @Test
    void testWriteFailsIfMessageWhenPartitionMapperEncountersError() throws Exception {
        Vertx vertx  = Vertx.vertx();
        KafkaProducerConfig producerConfig = defaultConfig(1024);

        KafkaMessageQueue<String> queue = new KafkaMessageQueue<>(
                vertx,
                producerConfig,
                getMessageSerializer(),
                message -> {throw new RuntimeException();}
        );

        val result = queue.writeBatch(List.of("a"), "index-1");
        Assertions.assertFalse(result.isSuccess());
        Assertions.assertInstanceOf(RuntimeException.class, result.getThrowable());
    }

    private AdminClient mockAdminClientReturning(final Config topicConfig, final ConfigResource resource) throws Exception {
        AdminClient adminClient = mock(AdminClient.class);
        DescribeConfigsResult describeResult = mock(DescribeConfigsResult.class);
        KafkaFuture<Map<ConfigResource, Config>> future = mock(KafkaFuture.class);
        when(future.get()).thenReturn(Map.of(resource, topicConfig));
        when(describeResult.all()).thenReturn(future);
        when(adminClient.describeConfigs(any())).thenReturn(describeResult);
        return adminClient;
    }

    @Test
    void testGetTopicRetentionMs_ReturnsConfiguredValue() throws Exception {
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, TOPIC_NAME);
        ConfigEntry retentionEntry = new ConfigEntry(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(RETENTION_MS));
        Config topicConfig = new Config(Collections.singleton(retentionEntry));
        AdminClient adminClient = mockAdminClientReturning(topicConfig, resource);

        try (var mocked = mockStatic(AdminClient.class)) {
            mocked.when(() -> AdminClient.create(any(Properties.class))).thenReturn(adminClient);

            assertEquals(RETENTION_MS, buildMessageQueue().getRetentionMs());
        }
    }

    @Test
    void testGetTopicRetentionMs_WhenRetentionNotSet_Throws() throws Exception {
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, TOPIC_NAME);
        Config topicConfig = new Config(Collections.emptyList());
        AdminClient adminClient = mockAdminClientReturning(topicConfig, resource);

        try (var mocked = mockStatic(AdminClient.class)) {
            mocked.when(() -> AdminClient.create(any(Properties.class))).thenReturn(adminClient);

            TopicRetentionNotFoundException ex = assertThrows(TopicRetentionNotFoundException.class, buildMessageQueue()::getRetentionMs);
            assertTrue(ex.getMessage().contains("retentionMs not found for Kafka Topic"));
        }
    }

    @Test
    void testGetTopicRetentionMs_WhenTopicConfigMissing_Throws() throws Exception {
        AdminClient adminClient = mock(AdminClient.class);
        DescribeConfigsResult describeResult = mock(DescribeConfigsResult.class);
        KafkaFuture<Map<ConfigResource, Config>> future = mock(KafkaFuture.class);
        when(future.get()).thenReturn(Collections.emptyMap());
        when(describeResult.all()).thenReturn(future);
        when(adminClient.describeConfigs(any())).thenReturn(describeResult);

        try (var mocked = mockStatic(AdminClient.class)) {
            mocked.when(() -> AdminClient.create(any(Properties.class))).thenReturn(adminClient);

            TopicRetentionResolutionException ex = assertThrows(TopicRetentionResolutionException.class, buildMessageQueue()::getRetentionMs);
            assertTrue(ex.getMessage().contains("No config for topic"));
        }
    }

    @Test
    void testGetTopicRetentionMs_WhenDescribeFails_WrapsException() throws Exception {
        AdminClient adminClient = mock(AdminClient.class);
        DescribeConfigsResult describeResult = mock(DescribeConfigsResult.class);
        KafkaFuture<Map<ConfigResource, Config>> future = mock(KafkaFuture.class);
        when(future.get()).thenThrow(new ExecutionException(new RuntimeException("broker unreachable")));
        when(describeResult.all()).thenReturn(future);
        when(adminClient.describeConfigs(any())).thenReturn(describeResult);

        try (var mocked = mockStatic(AdminClient.class)) {
            mocked.when(() -> AdminClient.create(any(Properties.class))).thenReturn(adminClient);

            TopicRetentionResolutionException ex = assertThrows(TopicRetentionResolutionException.class, buildMessageQueue()::getRetentionMs);
            assertTrue(ex.getMessage().contains("Exception occured while fetching topic config"));
        }
    }

    private static @NonNull MessageSerializer<String> getMessageSerializer() {
        return new MessageSerializer<>() {
            @Override
            public byte[] serialize(String value) {
                return value.getBytes(StandardCharsets.UTF_8);
            }
        };
    }

    private static KafkaProducerConfig defaultConfig(int maxRequestSize) {
        return KafkaProducerConfig.builder()
                .bootstrapServers(kafka.getBootstrapServers())
                .properties(Map.of(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, String.valueOf(maxRequestSize)))
                .topicName("test")
                .build();
    }

    private MessageQueue<String> buildMessageQueue() {
        Vertx vertx = Vertx.vertx();
        final KafkaProducerConfig config = KafkaProducerConfig.builder()
                .bootstrapServers(BOOTSTRAP_SERVERS)
                .topicName(TOPIC_NAME)
                .build();
        final MessageSerializer<String> serializer = String::getBytes;
        return new KafkaMessageQueue<>(vertx, config, serializer, null);
    }
}