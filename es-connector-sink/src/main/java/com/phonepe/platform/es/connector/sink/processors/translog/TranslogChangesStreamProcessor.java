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

package com.phonepe.platform.es.connector.sink.processors.translog;

import com.google.inject.Inject;
import com.google.inject.assistedinject.Assisted;
import com.phonepe.plaftorm.es.replicator.commons.interfaces.Lifecycle;
import com.phonepe.plaftorm.es.replicator.commons.queue.MessageQueueConsumer;
import com.phonepe.platform.es.connector.sink.config.TranslogChangesStreamProcessorConfig;
import com.phonepe.platform.es.connector.sink.events.SinkEventsPublisher;
import com.phonepe.platform.es.connector.sink.factories.TranslogChangesQueueConsumerFactory;
import com.phonepe.platform.es.replicator.models.ErrorCode;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;
import dev.failsafe.Failsafe;
import dev.failsafe.RetryPolicy;
import java.time.Duration;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class TranslogChangesStreamProcessor implements Lifecycle {
    private final TranslogChangesHandler translogChangesHandler;
    private final MessageQueueConsumer<TranslogChanges> translogChangesConsumer;
    private final SinkEventsPublisher sinkEventsPublisher;
    private final RetryPolicy<TranslogChangeProcessResult> translogChangeProcessResultRetryPolicy;

    @Inject
    public TranslogChangesStreamProcessor(final TranslogChangesHandler translogChangesHandler,
                                          final TranslogChangesQueueConsumerFactory queueConsumerFactory,
                                          final TranslogChangesStreamProcessorConfig translogChangesStreamProcessorConfig,
                                          final SinkEventsPublisher sinkEventsPublisher,
                                          @Assisted final String instanceId) {
        this.translogChangesHandler = translogChangesHandler;
        this.translogChangesConsumer = queueConsumerFactory.create(instanceId);
        this.sinkEventsPublisher = sinkEventsPublisher;
        this.translogChangeProcessResultRetryPolicy = RetryPolicy.<TranslogChangeProcessResult>builder()
                .handleResultIf(this::shouldRetryProcessing)
                .withDelay(Duration.ofSeconds(translogChangesStreamProcessorConfig.getRetryConfig().getDelayInSecs()))
                .withMaxRetries(translogChangesStreamProcessorConfig.getRetryConfig().getMaxRetries())
                .onFailure(event -> log.error("Translog replay failed with response: {}", event.getResult()))
                .onFailedAttempt(event -> log.error("Translog replay attempt failed with response: {}", event.getLastResult(), event.getLastException()))
                .onSuccess(event -> {
                    log.debug("Replay successful at seq: {}", event.getResult()
                            .getLastSuccessfulSequence());
                })
                .build();
    }


    private void handleChangeEvent(TranslogChanges translogChanges) {
        TranslogChangeProcessResult result = Failsafe.with(translogChangeProcessResultRetryPolicy)
                .get(() -> translogChangesHandler.process(translogChanges));

        if (!result.isSuccess()) {
            log.error("Application failed: {}, msg: {}", result.getErrorCode(), result.getErrorMessage());
        }
    }

    private boolean shouldRetryProcessing(final TranslogChangeProcessResult result) {
        boolean shouldRetry = !result.isSuccess();
        if (shouldRetry) {
            log.debug("Retrying translog replay: {}", result);
            sinkEventsPublisher.fireTranslogReplayRetryAttempted(result);
        }
        return shouldRetry;
    }

    @Override
    public void start() throws Exception {
        translogChangesConsumer.registerHandler(this::handleChangeEvent);
        translogChangesConsumer.registerExceptionHandler(this::handleException);
        translogChangesConsumer.startConsumer();
    }

    private void handleException(TranslogChanges translogChanges,
                                 Exception exception) {
        sinkEventsPublisher.fireExceptionEvent(translogChanges, exception);
    }

    @Override
    public void stop() throws Exception {
        translogChangesConsumer.stopConsumer();
    }
}
