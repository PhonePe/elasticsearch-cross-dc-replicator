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

import io.appform.signals.signals.ConsumingSyncSignal;
import lombok.extern.slf4j.Slf4j;
import lombok.val;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.function.Consumer;
import java.util.stream.Collectors;

@Slf4j
public final class JobExecutor<T> {
    private final ExecutorService executorService;
    private final ConsumingSyncSignal<JobExecutionResult<T>> jobCompleted = new ConsumingSyncSignal<>();
    private final ConsumingSyncSignal<JobContext<T>> jobStarted = new ConsumingSyncSignal<>();
    private final Map<String, JobContext<T>> contexts = new ConcurrentHashMap<>();

    public JobExecutor(ExecutorService executorService) {
        this.executorService = executorService;
        this.onComplete().connect(r -> {
            log.debug("Cleaning up context for job: {}", r.getJob().jobId());
            contexts.remove(r.getJob().jobId());
        });
    }

    public ConsumingSyncSignal<JobExecutionResult<T>> onComplete() {
        return jobCompleted;
    }

    public ConsumingSyncSignal<JobContext<T>> onStarted() {
        return jobStarted;
    }

    public boolean isJobRunning(String jobId) {
        return Optional.ofNullable(contexts.get(jobId))
                .map(x ->  !(x.isCancelled() || x.isStopped()))
                .orElse(false);
    }

    public void schedule(
            final JobTopology<T> job,
            final JobResponseCombiner<T> responseCombiner,
            final Consumer<JobExecutionResult<T>> resultHandler) {
        schedule(Collections.singletonList(job), responseCombiner, resultHandler);
    }

    public void schedule(
            final List<Job<T>> jobs,
            final JobResponseCombiner<T> responseCombiner,
            final Consumer<JobExecutionResult<T>> resultHandler) {

        jobs.forEach(job -> {
            val id = job.jobId();
            log.info("Executing job {}", id);
            contexts.computeIfAbsent(id, k -> {
                val context = new JobContext<>(job, resultHandler);
                val jobFuture = executorService.submit(() -> {
                    JobUtils.executeSingleJob(context, responseCombiner, job);

                    if(context.isCancelled()) {
                        responseCombiner.handleCancel();
                    }
                    val result = responseCombiner.buildResult(job);
                    context.getHandler().accept(result);
                    jobCompleted.dispatch(result);
                    return result;
                });
                context.setFuture(jobFuture);
                onStarted().dispatch(context);
                return context;
            });
        });
    }

    public void cancel(String execId) {
        val ctx = contexts.computeIfPresent(execId, (id, value) -> {
            log.info("Stopping/cancelling task: {}", execId);
            value.markStopped();
            value.markCancelled();
            value.getFuture().cancel(false);
            return value;
        });

        if (ctx != null) {
            log.info("Removed job: {} from the executor ", execId);
            contexts.remove(execId);
        }
    }

    public List<String> getAllRunningJobIds() {
        return this.contexts.keySet().stream()
                .filter(job -> !contexts.get(job).isCancelled() && !contexts.get(job).isStopped())
                .collect(Collectors.toList());
    }
}
