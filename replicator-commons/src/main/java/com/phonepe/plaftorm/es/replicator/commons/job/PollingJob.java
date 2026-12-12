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

package com.phonepe.plaftorm.es.replicator.commons.job;

import com.codahale.metrics.DefaultSettableGauge;
import com.codahale.metrics.MetricRegistry;
import com.phonepe.plaftorm.es.replicator.commons.strategy.*;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import lombok.val;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;


@Slf4j
public abstract class PollingJob<T> implements Job<T> {
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final AtomicInteger consecutiveFailures = new AtomicInteger(0);

    private final PollWaitStrategy pollWaitStrategy;
    private final PollingJobType pollingJobType;
    private final MetricRegistry metricRegistry;
    private final ReplicatorClusterInfo replicatorClusterInfo;

    private static final Map<String, DefaultSettableGauge<Long>> defaultSettableGaugeMap = new ConcurrentHashMap<>();
    private static final String POLLING_GAUGE = "es.replicator.source.%s.poll.%s.job.time";

    public PollingJob(PollingJobType jobtype, PollConfig pollConfig, MetricRegistry metricRegistry, ReplicatorClusterInfo replicatorClusterInfo) {
        this.pollingJobType = jobtype;
        this.metricRegistry = metricRegistry;
        this.replicatorClusterInfo = replicatorClusterInfo;
        this.pollWaitStrategy = pollConfig.accept(new PollConfig.PollConfigVisitor<>() {
            @Override
            public PollWaitStrategy visit(final FixedTimeWaitPollConfig config) {
                return new FixedTimeWaitStrategy(config);
            }

            @Override
            public PollWaitStrategy visit(final AdaptivePollWaitStrategyConfig config) {
                return new AdaptivePollWaitStrategyImpl(config);
            }
        });
    }


    @SneakyThrows
    @Override
    public void cancel() {
        this.cancelled.set(true);
    }

    @SneakyThrows
    @Override
    public T execute(final JobContext<T> context, final JobResponseCombiner<T> responseCombiner) {
            this.init();
            try {
                while (true) {

                    if (cancelled.get() || context.isCancelled() || context.isStopped()) {
                        log.info("Task {} was cancelled/stopped. Stopping polling", jobId());
                        break;
                    }

                    try {
                        int workCount = poll(context, responseCombiner);
                        responseCombiner.combine(this, null);
                        metricRegistry.meter((String.format("es.replicator.source.%s.poll.%s.rate", replicatorClusterInfo.getName(), pollingJobType))).mark();
                        resetFailureCount();
                        recordPoll();
                        pollWaitStrategy.waitForNextPoll(workCount);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                    } catch (Exception e) {
                        log.error("Error executing task: ", e);
                        pollWaitStrategy.waitForNextPollOnException(consecutiveFailures.incrementAndGet());
                    }
                }
            } finally {
                cleanup();
            }
        return responseCombiner.current();
    }

    private void recordPoll() {
        String seqNoMetricName = String.format(POLLING_GAUGE, replicatorClusterInfo.getName(), this.pollingJobType);

        val gauge = defaultSettableGaugeMap.computeIfAbsent(seqNoMetricName,
                k -> this.metricRegistry.register(seqNoMetricName, new DefaultSettableGauge<>(System.currentTimeMillis())));

        gauge.setValue(System.currentTimeMillis());
    }

    public abstract void init();

    public abstract int poll(final JobContext<T> context, final JobResponseCombiner<T> responseCombiner);

    private void resetFailureCount() {
        consecutiveFailures.set(0);
    }
}
