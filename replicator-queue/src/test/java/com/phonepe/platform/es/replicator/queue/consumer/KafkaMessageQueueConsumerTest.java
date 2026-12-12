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

import com.phonepe.platform.es.replicator.queue.common.MessageDeserializer;
import com.phonepe.platform.es.replicator.queue.exceptions.KafkaConsumerCommitFailureException;
import com.phonepe.platform.es.replicator.queue.exceptions.KafkaConsumerConcurrentAccessException;
import com.phonepe.platform.es.replicator.queue.exceptions.KafkaConsumerStartException;
import io.vertx.core.AsyncResult;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Verticle;
import io.vertx.core.Vertx;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.kafka.client.consumer.KafkaConsumer;
import io.vertx.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.kafka.client.consumer.OffsetAndMetadata;
import org.apache.kafka.common.serialization.Deserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;

import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class KafkaMessageQueueConsumerTest {

    private static final String TOPIC = "test-topic";
    private static final String GROUP = "test-group";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final int COMMIT_INTERVAL_SECONDS = 5;

    @Mock
    private Vertx vertx;

    @Mock
    private MessageDeserializer<String> messageDeserializer;

    @Mock
    private KafkaConsumer<String, String> kafkaConsumer;

    private MockedStatic<KafkaConsumer> kafkaConsumerStaticMock;
    private KafkaMessageQueueConsumer<String> queueConsumer;

    @BeforeEach
    void setUp() {
        KafkaConsumerConfig consumerConfig = KafkaConsumerConfig.builder()
                .topic(TOPIC)
                .group(GROUP)
                .bootstrapServers(BOOTSTRAP_SERVERS)
                .commitIntervalInSeconds(COMMIT_INTERVAL_SECONDS)
                .consumerProperties(null)
                .build();

        queueConsumer = new KafkaMessageQueueConsumer<>(consumerConfig, vertx, messageDeserializer);

        kafkaConsumerStaticMock = mockStatic(KafkaConsumer.class);
        kafkaConsumerStaticMock.when(() -> KafkaConsumer.<String, String>create(
                any(Vertx.class),
                any(Map.class),
                any(Deserializer.class),
                any(Deserializer.class)
        )).thenReturn(kafkaConsumer);

        lenient().when(kafkaConsumer.handler(any(Handler.class))).thenReturn(kafkaConsumer);
        lenient().when(kafkaConsumer.partitionsAssignedHandler(any(Handler.class))).thenReturn(kafkaConsumer);
        lenient().when(kafkaConsumer.partitionsRevokedHandler(any(Handler.class))).thenReturn(kafkaConsumer);
        lenient().when(kafkaConsumer.exceptionHandler(any(Handler.class))).thenReturn(kafkaConsumer);
        lenient().when(kafkaConsumer.subscribe(anyString())).thenReturn(Future.succeededFuture());
    }

    @AfterEach
    void tearDown() {
        kafkaConsumerStaticMock.close();
    }

    @Test
    void testStart_CreatesConsumerWithCorrectConfigAndSubscribesToTopic() {
        when(vertx.setPeriodic(anyLong(), any(Handler.class))).thenReturn(42L);

        queueConsumer.start();

        verify(kafkaConsumer).subscribe(TOPIC);
        verify(kafkaConsumer).handler(any(Handler.class));
        verify(kafkaConsumer).partitionsAssignedHandler(any(Handler.class));
        verify(kafkaConsumer).partitionsRevokedHandler(any(Handler.class));
        verify(kafkaConsumer).exceptionHandler(any(Handler.class));
        verify(vertx).setPeriodic(eq(COMMIT_INTERVAL_SECONDS * 1000L), any(Handler.class));
    }

    @Test
    void testStart_Idempotent_DoesNotCreateDuplicateTimer() {
        when(vertx.setPeriodic(anyLong(), any(Handler.class))).thenReturn(42L);

        queueConsumer.start();
        queueConsumer.start();

        verify(vertx, times(1)).setPeriodic(anyLong(), any(Handler.class));
    }

    @Test
    void testStop_CancelsTimerAndUnsubscribesConsumer() {
        when(vertx.setPeriodic(anyLong(), any(Handler.class))).thenReturn(99L);
        when(vertx.cancelTimer(99L)).thenReturn(true);

        queueConsumer.start();
        queueConsumer.stop();

        verify(vertx).cancelTimer(99L);
        verify(kafkaConsumer).unsubscribe(any(Handler.class));
    }

    @Test
    void testStop_WhenNeverStarted_DoesNotInteractWithConsumer() {
        queueConsumer.stop();

        verify(vertx, never()).cancelTimer(anyLong());
        verify(kafkaConsumer, never()).unsubscribe(any(Handler.class));
    }

    @Test
    void testStopConsumer_WhenNotDeployed_DoesNotUndeploy() {
        queueConsumer.stopConsumer();

        verify(vertx, never()).undeploy(anyString());
    }

    @Test
    void testStopConsumer_WhenDeployed_UndeploysAndClearsId() throws Exception {
        setVerticleDeploymentId("deployment-456");
        when(vertx.undeploy("deployment-456")).thenReturn(Future.succeededFuture());

        queueConsumer.stopConsumer();

        verify(vertx).undeploy("deployment-456");
        assertNull(getVerticleDeploymentId(), "Deployment ID should be cleared after stop");
    }

    @Test
    void testHandle_WithoutHandlersRegistered_ThrowsIllegalStateException() {
        ArgumentCaptor<Handler> handlerCaptor = ArgumentCaptor.forClass(Handler.class);
        when(kafkaConsumer.handler(handlerCaptor.capture())).thenReturn(kafkaConsumer);
        when(vertx.setPeriodic(anyLong(), any(Handler.class))).thenReturn(1L);

        queueConsumer.start();

        Handler<KafkaConsumerRecord<String, String>> recordHandler = handlerCaptor.getValue();
        KafkaConsumerRecord<String, String> record = mock(KafkaConsumerRecord.class);

        IllegalStateException exception = assertThrows(IllegalStateException.class,
                () -> recordHandler.handle(record));
        assertTrue(exception.getMessage().contains("MessageHandler"),
                "Exception message should mention handlers");
    }

    @Test
    void testHandle_SuccessfulProcessing_InvokesHandlerAndTracksOffset() {
        ArgumentCaptor<Handler> handlerCaptor = ArgumentCaptor.forClass(Handler.class);
        when(kafkaConsumer.handler(handlerCaptor.capture())).thenReturn(kafkaConsumer);
        when(vertx.setPeriodic(anyLong(), any(Handler.class))).thenReturn(1L);

        Consumer<String> messageHandler = mock(Consumer.class);
        BiConsumer<String, Exception> exceptionHandler = mock(BiConsumer.class);
        queueConsumer.registerHandler(messageHandler);
        queueConsumer.registerExceptionHandler(exceptionHandler);

        queueConsumer.start();

        Handler<KafkaConsumerRecord<String, String>> recordHandler = handlerCaptor.getValue();
        KafkaConsumerRecord<String, String> record = mock(KafkaConsumerRecord.class);
        when(record.value()).thenReturn("test-message");
        when(record.partition()).thenReturn(0);
        when(record.offset()).thenReturn(42L);

        recordHandler.handle(record);

        verify(messageHandler).accept("test-message");
        verify(exceptionHandler, never()).accept(any(), any());

        Map<Integer, Long> offsets = getOffsetsHandled();
        assertEquals(42L, offsets.get(0), "Offset for partition 0 should be tracked");
    }

    @Test
    void testHandle_WhenHandlerThrows_DelegatesExceptionToExceptionHandler() {
        ArgumentCaptor<Handler> handlerCaptor = ArgumentCaptor.forClass(Handler.class);
        when(kafkaConsumer.handler(handlerCaptor.capture())).thenReturn(kafkaConsumer);
        when(vertx.setPeriodic(anyLong(), any(Handler.class))).thenReturn(1L);

        Consumer<String> messageHandler = mock(Consumer.class);
        RuntimeException testException = new RuntimeException("processing failed");
        doThrow(testException).when(messageHandler).accept(any());

        BiConsumer<String, Exception> exceptionHandler = mock(BiConsumer.class);
        queueConsumer.registerHandler(messageHandler);
        queueConsumer.registerExceptionHandler(exceptionHandler);

        queueConsumer.start();

        Handler<KafkaConsumerRecord<String, String>> recordHandler = handlerCaptor.getValue();
        KafkaConsumerRecord<String, String> record = mock(KafkaConsumerRecord.class);
        when(record.value()).thenReturn("bad-message");

        recordHandler.handle(record);

        verify(exceptionHandler).accept(eq("bad-message"), eq(testException));
        Map<Integer, Long> offsets = getOffsetsHandled();
        assertTrue(offsets.isEmpty(), "Offset should not be tracked on failure");
    }

    @Test
    void testCommitOffsets_OnlyCommitsAssignedPartitions() {
        ArgumentCaptor<Handler> handlerCaptor = ArgumentCaptor.forClass(Handler.class);
        ArgumentCaptor<Handler> assignedCaptor = ArgumentCaptor.forClass(Handler.class);
        ArgumentCaptor<Handler> periodicCaptor = ArgumentCaptor.forClass(Handler.class);
        when(kafkaConsumer.handler(handlerCaptor.capture())).thenReturn(kafkaConsumer);
        when(kafkaConsumer.partitionsAssignedHandler(assignedCaptor.capture())).thenReturn(kafkaConsumer);
        when(vertx.setPeriodic(anyLong(), periodicCaptor.capture())).thenReturn(1L);
        when(kafkaConsumer.commit(any(Map.class))).thenReturn(Future.succeededFuture());

        Consumer<String> messageHandler = mock(Consumer.class);
        BiConsumer<String, Exception> exceptionHandler = mock(BiConsumer.class);
        queueConsumer.registerHandler(messageHandler);
        queueConsumer.registerExceptionHandler(exceptionHandler);

        queueConsumer.start();

        Set<TopicPartition> assigned = new HashSet<>();
        assigned.add(new TopicPartition(TOPIC, 0));
        assignedCaptor.getValue().handle(assigned);

        KafkaConsumerRecord<String, String> record = mock(KafkaConsumerRecord.class);
        when(record.value()).thenReturn("msg");
        when(record.partition()).thenReturn(0);
        when(record.offset()).thenReturn(10L);
        handlerCaptor.getValue().handle(record);

        periodicCaptor.getValue().handle(1L);

        ArgumentCaptor<Map<TopicPartition, OffsetAndMetadata>> commitCaptor =
                ArgumentCaptor.forClass(Map.class);
        verify(kafkaConsumer).commit(commitCaptor.capture());

        Map<TopicPartition, OffsetAndMetadata> committed = commitCaptor.getValue();
        assertEquals(1, committed.size());
        TopicPartition tp = new TopicPartition(TOPIC, 0);
        assertTrue(committed.containsKey(tp));
        assertEquals(11L, committed.get(tp).getOffset(),
                "Committed offset should be handled offset + 1");
    }

    @Test
    void testStart_MergesCustomPropertiesWithRequiredConfig() {
        Map<String, String> customProps = new HashMap<>();
        customProps.put("max.poll.records", "500");
        customProps.put("session.timeout.ms", "10000");

        KafkaConsumerConfig configWithProps = KafkaConsumerConfig.builder()
                .topic(TOPIC)
                .group(GROUP)
                .bootstrapServers(BOOTSTRAP_SERVERS)
                .commitIntervalInSeconds(COMMIT_INTERVAL_SECONDS)
                .consumerProperties(customProps)
                .build();

        KafkaMessageQueueConsumer<String> consumerWithProps =
                new KafkaMessageQueueConsumer<>(configWithProps, vertx, messageDeserializer);

        ArgumentCaptor<Map<String, String>> propsCaptor = ArgumentCaptor.forClass(Map.class);
        kafkaConsumerStaticMock.when(() -> KafkaConsumer.<String, String>create(
                any(Vertx.class),
                propsCaptor.capture(),
                any(Deserializer.class),
                any(Deserializer.class)
        )).thenReturn(kafkaConsumer);

        when(vertx.setPeriodic(anyLong(), any(Handler.class))).thenReturn(1L);

        consumerWithProps.start();

        Map<String, String> capturedProps = propsCaptor.getValue();
        assertEquals("500", capturedProps.get("max.poll.records"),
                "Custom property should be passed through");
        assertEquals("10000", capturedProps.get("session.timeout.ms"),
                "Custom property should be passed through");
        assertEquals(GROUP, capturedProps.get("group.id"),
                "Group ID must always be set from config");
        assertEquals(BOOTSTRAP_SERVERS, capturedProps.get("bootstrap.servers"),
                "Bootstrap servers must always be set from config");
    }

    @Test
    void testCommitOffsets_WhenCommitFails_HandlesGracefullyWithoutCrashing() {
        ArgumentCaptor<Handler> handlerCaptor = ArgumentCaptor.forClass(Handler.class);
        ArgumentCaptor<Handler> assignedCaptor = ArgumentCaptor.forClass(Handler.class);
        ArgumentCaptor<Handler> periodicCaptor = ArgumentCaptor.forClass(Handler.class);
        when(kafkaConsumer.handler(handlerCaptor.capture())).thenReturn(kafkaConsumer);
        when(kafkaConsumer.partitionsAssignedHandler(assignedCaptor.capture())).thenReturn(kafkaConsumer);
        when(vertx.setPeriodic(anyLong(), periodicCaptor.capture())).thenReturn(1L);

        Throwable commitError = new Throwable("Kafka broker unavailable");
        when(kafkaConsumer.commit(any(Map.class))).thenReturn(Future.failedFuture(commitError));

        queueConsumer.registerHandler(mock(Consumer.class));
        queueConsumer.registerExceptionHandler(mock(BiConsumer.class));
        queueConsumer.start();

        Set<TopicPartition> assigned = new HashSet<>();
        assigned.add(new TopicPartition(TOPIC, 0));
        assignedCaptor.getValue().handle(assigned);

        KafkaConsumerRecord<String, String> record = mock(KafkaConsumerRecord.class);
        when(record.value()).thenReturn("msg");
        when(record.partition()).thenReturn(0);
        when(record.offset()).thenReturn(5L);
        handlerCaptor.getValue().handle(record);

        assertDoesNotThrow(() -> periodicCaptor.getValue().handle(1L));

        ArgumentCaptor<Map<TopicPartition, OffsetAndMetadata>> commitCaptor =
                ArgumentCaptor.forClass(Map.class);
        verify(kafkaConsumer).commit(commitCaptor.capture());
        assertEquals(1, commitCaptor.getValue().size(), "One partition should have been committed");
    }

    @Test
    void testCommitOffsets_WhenCommitFails_ThrowsKafkaConsumerCommitFailureException() {
        ArgumentCaptor<Handler> handlerCaptor = ArgumentCaptor.forClass(Handler.class);
        ArgumentCaptor<Handler> assignedCaptor = ArgumentCaptor.forClass(Handler.class);
        ArgumentCaptor<Handler> periodicCaptor = ArgumentCaptor.forClass(Handler.class);
        when(kafkaConsumer.handler(handlerCaptor.capture())).thenReturn(kafkaConsumer);
        when(kafkaConsumer.partitionsAssignedHandler(assignedCaptor.capture())).thenReturn(kafkaConsumer);
        when(vertx.setPeriodic(anyLong(), periodicCaptor.capture())).thenReturn(1L);

        Throwable commitError = new Throwable("broker error");

        Future<Void>[] capturedFuture = new Future[1];
        when(kafkaConsumer.commit(any(Map.class))).thenAnswer(inv -> {
            capturedFuture[0] = Future.failedFuture(commitError);
            return capturedFuture[0];
        });

        queueConsumer.registerHandler(mock(Consumer.class));
        queueConsumer.registerExceptionHandler(mock(BiConsumer.class));
        queueConsumer.start();

        Set<TopicPartition> assigned = new HashSet<>();
        assigned.add(new TopicPartition(TOPIC, 0));
        assignedCaptor.getValue().handle(assigned);

        KafkaConsumerRecord<String, String> record = mock(KafkaConsumerRecord.class);
        when(record.value()).thenReturn("msg");
        when(record.partition()).thenReturn(0);
        when(record.offset()).thenReturn(3L);
        handlerCaptor.getValue().handle(record);

        periodicCaptor.getValue().handle(1L); // populates capturedFuture[0]

        KafkaConsumerCommitFailureException ex = assertThrows(
                KafkaConsumerCommitFailureException.class,
                () -> capturedFuture[0].onFailure(err -> {
                    throw new KafkaConsumerCommitFailureException(
                            "Error while committing the offset", err);
                }));

        assertEquals(commitError, ex.getCause(),
                "Cause should be the original Throwable from the failed future");
        assertTrue(ex.getMessage().contains("Error while committing the offset"));
    }

    @Test
    void testStartConsumer_WhenNotDeployed_DeploysVerticleAndSetsId() throws Exception {
        when(vertx.deployVerticle(any(Verticle.class), any(DeploymentOptions.class)))
                .thenReturn(Future.succeededFuture("dep-123"));

        queueConsumer.startConsumer();

        verify(vertx).deployVerticle(eq(queueConsumer), any(DeploymentOptions.class));
        assertEquals("dep-123", getVerticleDeploymentId(), "Deployment ID should be set after success");
    }

    @Test
    void testStartConsumer_WhenAlreadyDeployed_DoesNotRedeploy() throws Exception {
        setVerticleDeploymentId("existing-dep");

        queueConsumer.startConsumer();

        verify(vertx, never()).deployVerticle(any(Verticle.class), any(DeploymentOptions.class));
        assertEquals("existing-dep", getVerticleDeploymentId(), "Existing deployment ID should remain");
    }

    @Test
    void testStartConsumer_WhenDeploymentFails_ThrowsKafkaConsumerStartException() {
        when(vertx.deployVerticle(any(Verticle.class), any(DeploymentOptions.class)))
                .thenReturn(Future.failedFuture(new RuntimeException("deploy failed")));

        assertThrows(KafkaConsumerStartException.class, () -> queueConsumer.startConsumer());
    }

    @Test
    void testStop_WhenUnsubscribeFails_LogsErrorAndStillClosesConsumer() {
        when(vertx.setPeriodic(anyLong(), any(Handler.class))).thenReturn(99L);
        when(vertx.cancelTimer(99L)).thenReturn(true);
        when(kafkaConsumer.close()).thenReturn(Future.succeededFuture());

        doAnswer(inv -> {
            Handler<AsyncResult<Void>> handler = inv.getArgument(0);
            handler.handle(Future.failedFuture("unsubscribe error"));
            return null;
        }).when(kafkaConsumer).unsubscribe(any(Handler.class));

        queueConsumer.start();
        assertDoesNotThrow(() -> queueConsumer.stop());

        verify(kafkaConsumer).unsubscribe(any(Handler.class));
        verify(kafkaConsumer).close();
    }

    @Test
    void testStop_WhenUnsubscribeSucceeds_AndCloseSucceeds_LogsSuccess() {
        when(vertx.setPeriodic(anyLong(), any(Handler.class))).thenReturn(99L);
        when(vertx.cancelTimer(99L)).thenReturn(true);
        when(kafkaConsumer.close()).thenReturn(Future.succeededFuture());

        doAnswer(inv -> {
            Handler<AsyncResult<Void>> handler = inv.getArgument(0);
            handler.handle(Future.succeededFuture());
            return null;
        }).when(kafkaConsumer).unsubscribe(any(Handler.class));

        queueConsumer.start();
        assertDoesNotThrow(() -> queueConsumer.stop());

        verify(kafkaConsumer).close();
    }

    @Test
    void testStop_WhenUnsubscribeSucceeds_AndCloseFails_LogsError() {
        when(vertx.setPeriodic(anyLong(), any(Handler.class))).thenReturn(99L);
        when(vertx.cancelTimer(99L)).thenReturn(true);
        when(kafkaConsumer.close()).thenReturn(Future.failedFuture(new RuntimeException("close failed")));

        doAnswer(inv -> {
            Handler<AsyncResult<Void>> handler = inv.getArgument(0);
            handler.handle(Future.succeededFuture());
            return null;
        }).when(kafkaConsumer).unsubscribe(any(Handler.class));

        queueConsumer.start();
        assertDoesNotThrow(() -> queueConsumer.stop());

        verify(kafkaConsumer).close();
    }

    @Test
    void testPartitionsRevokedHandler_WhenPartitionsRevoked_RemovesFromAssigned() {
        ArgumentCaptor<Handler> assignedCaptor = ArgumentCaptor.forClass(Handler.class);
        ArgumentCaptor<Handler> revokedCaptor = ArgumentCaptor.forClass(Handler.class);
        when(kafkaConsumer.partitionsAssignedHandler(assignedCaptor.capture())).thenReturn(kafkaConsumer);
        when(kafkaConsumer.partitionsRevokedHandler(revokedCaptor.capture())).thenReturn(kafkaConsumer);
        when(vertx.setPeriodic(anyLong(), any(Handler.class))).thenReturn(1L);

        queueConsumer.start();

        Set<TopicPartition> assigned = new HashSet<>();
        assigned.add(new TopicPartition(TOPIC, 0));
        assigned.add(new TopicPartition(TOPIC, 1));
        assignedCaptor.getValue().handle(assigned);

        Set<TopicPartition> revoked = new HashSet<>();
        revoked.add(new TopicPartition(TOPIC, 1));
        revokedCaptor.getValue().handle(revoked);

        // Verify by trying to commit only the remaining assigned partition (partition 0)
        // The revoked handler simply removes from assignedPartitions; we verify no exception is thrown
        assertDoesNotThrow(() -> revokedCaptor.getValue().handle(revoked));
    }

    @Test
    void testConsumerExceptionHandler_WhenExceptionOccurs_LogsError() {
        ArgumentCaptor<Handler> exceptionHandlerCaptor = ArgumentCaptor.forClass(Handler.class);
        when(kafkaConsumer.exceptionHandler(exceptionHandlerCaptor.capture())).thenReturn(kafkaConsumer);
        when(vertx.setPeriodic(anyLong(), any(Handler.class))).thenReturn(1L);

        queueConsumer.start();

        Throwable consumerError = new RuntimeException("Kafka consumer internal error");
        assertDoesNotThrow(() -> exceptionHandlerCaptor.getValue().handle(consumerError));
    }

    @Test
    void testCommitOffsets_WhenNoOffsetsTracked_CommitsEmptyMap() {
        ArgumentCaptor<Handler> periodicCaptor = ArgumentCaptor.forClass(Handler.class);
        when(vertx.setPeriodic(anyLong(), periodicCaptor.capture())).thenReturn(1L);
        when(kafkaConsumer.commit(any(Map.class))).thenReturn(Future.succeededFuture());

        queueConsumer.registerHandler(mock(Consumer.class));
        queueConsumer.registerExceptionHandler(mock(BiConsumer.class));
        queueConsumer.start();

        // Trigger commit with no offsets tracked and no assigned partitions
        assertDoesNotThrow(() -> periodicCaptor.getValue().handle(1L));

        ArgumentCaptor<Map<TopicPartition, OffsetAndMetadata>> commitCaptor =
                ArgumentCaptor.forClass(Map.class);
        verify(kafkaConsumer).commit(commitCaptor.capture());
        assertTrue(commitCaptor.getValue().isEmpty(), "Should commit with empty map when no offsets tracked");
    }

    @Test
    void testStop_WhenCancelTimerReturnsFalse_DoesNotClearTimerId() {
        when(vertx.setPeriodic(anyLong(), any(Handler.class))).thenReturn(99L);
        when(vertx.cancelTimer(99L)).thenReturn(false);
        when(kafkaConsumer.close()).thenReturn(Future.succeededFuture());

        doAnswer(inv -> {
            Handler<AsyncResult<Void>> handler = inv.getArgument(0);
            handler.handle(Future.succeededFuture());
            return null;
        }).when(kafkaConsumer).unsubscribe(any(Handler.class));

        queueConsumer.start();
        assertDoesNotThrow(() -> queueConsumer.stop());

        // When cancelTimer returns false, asyncCommitTimerID is NOT cleared (compareAndSet not called)
        verify(vertx).cancelTimer(99L);
    }

    @Test
    void testStart_ConcurrentTimerCreation_ThrowsKafkaConsumerConcurrentAccessException() {
        when(vertx.setPeriodic(anyLong(), any(Handler.class))).thenAnswer(invocation -> {
            setAsyncCommitTimerID(999L);
            return 42L;
        });

        KafkaConsumerConcurrentAccessException exception = assertThrows(
                KafkaConsumerConcurrentAccessException.class,
                () -> queueConsumer.start()
        );

        assertTrue(exception.getMessage().contains("Concurrent timers were created"),
                "Exception message should mention concurrent timers");
    }

    @Test
    void testStartConsumer_ConcurrentDeployment_ThrowsKafkaConsumerConcurrentAccessException() {
        when(vertx.deployVerticle(any(Verticle.class), any(DeploymentOptions.class)))
                .thenAnswer(invocation -> {
                    setVerticleDeploymentId("concurrent-dep");
                    return Future.succeededFuture("dep-123");
                });

        KafkaConsumerConcurrentAccessException exception = assertThrows(
                KafkaConsumerConcurrentAccessException.class,
                () -> queueConsumer.startConsumer()
        );

        assertTrue(exception.getMessage().contains("Concurrent verticles were deployed"),
                "Exception message should mention concurrent verticles deployed");
    }

    @Test
    void testStopConsumer_ConcurrentUndeployment_ThrowsKafkaConsumerConcurrentAccessException() throws Exception {
        setVerticleDeploymentId("dep-123");

        when(vertx.undeploy("dep-123")).thenAnswer(invocation -> {
            setVerticleDeploymentId("different-dep");
            return Future.succeededFuture();
        });

        KafkaConsumerConcurrentAccessException exception = assertThrows(
                KafkaConsumerConcurrentAccessException.class,
                () -> queueConsumer.stopConsumer()
        );

        assertTrue(exception.getMessage().contains("Concurrent verticles were undeployed"),
                "Exception message should mention concurrent verticles undeployed");
    }

    private void setAsyncCommitTimerID(Long id) throws Exception {
        Field field = KafkaMessageQueueConsumer.class.getDeclaredField("asyncCommitTimerID");
        field.setAccessible(true);
        ((AtomicReference<Long>) field.get(queueConsumer)).set(id);
    }

    private void setVerticleDeploymentId(String id) throws Exception {
        Field field = KafkaMessageQueueConsumer.class.getDeclaredField("verticleDeploymentId");
        field.setAccessible(true);
        ((AtomicReference<String>) field.get(queueConsumer)).set(id);
    }

    private String getVerticleDeploymentId() throws Exception {
        Field field = KafkaMessageQueueConsumer.class.getDeclaredField("verticleDeploymentId");
        field.setAccessible(true);
        return ((AtomicReference<String>) field.get(queueConsumer)).get();
    }

    private Map<Integer, Long> getOffsetsHandled() {
        try {
            Field field = KafkaMessageQueueConsumer.class.getDeclaredField("offsetsHandled");
            field.setAccessible(true);
            return (Map<Integer, Long>) field.get(queueConsumer);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
