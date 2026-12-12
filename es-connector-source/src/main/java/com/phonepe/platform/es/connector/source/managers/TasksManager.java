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

package com.phonepe.platform.es.connector.source.managers;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.phonepe.plaftorm.es.replicator.commons.job.Job;
import com.phonepe.plaftorm.es.replicator.commons.job.JobExecutor;
import com.phonepe.plaftorm.es.replicator.commons.job.VoidResponseCombiner;
import com.phonepe.platform.es.connector.source.events.SourceEventsPublisher;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.List;

@Slf4j
@Singleton
public class TasksManager {
    private final JobExecutor<Void> jobExecutor;
    private final SourceEventsPublisher sourceEventsPublisher;
    private final GracefulShutdownManager gracefulShutdownManager;

    @Inject
    public TasksManager(@NonNull final JobExecutor<Void> jobExecutor,
                        @NonNull final SourceEventsPublisher sourceEventsPublisher,
                        @NonNull final GracefulShutdownManager gracefulShutdownManager) {
        this.jobExecutor = jobExecutor;
        this.sourceEventsPublisher = sourceEventsPublisher;
        this.gracefulShutdownManager = gracefulShutdownManager;
        this.initializeJobListeners();
    }

    public void schedule(Job<Void> job) {
        jobExecutor.schedule(Collections.singletonList(job), VoidResponseCombiner.DEFAULT, x -> {});
    }

    public void cancel(String jobId) {
        jobExecutor.cancel(jobId);
        sourceEventsPublisher.fireTaskCancellationEvent(jobId);
    }

    public boolean isTaskRunning(String taskId) {
        return jobExecutor.isJobRunning(taskId);
    }

    public void schedule(final List<Job<Void>> jobs) {
        jobExecutor.schedule(jobs, VoidResponseCombiner.DEFAULT, x -> {});
    }

    public void shutdown() {
        gracefulShutdownManager.shutdown(this::cancelAllRunningJobs);
    }

    private void cancelAllRunningJobs() {
        final List<String> runningJobIds = jobExecutor.getAllRunningJobIds();
        runningJobIds.forEach(this::cancel);
    }

    private void initializeJobListeners() {
        setupJobCompletionListener();
        setupJobStartedListener();
    }

    private void setupJobStartedListener() {
        jobExecutor.onStarted().connect(context -> {
            log.debug("Job started: {}", context.getJobId());
            if (context.getJob().requiresShutdownCleanup()) {
                gracefulShutdownManager.registerTask();
            }
        });
    }

    private void setupJobCompletionListener() {
        jobExecutor.onComplete().connect(result -> {
            if (result.getJob().requiresShutdownCleanup()) {
                gracefulShutdownManager.taskCompleted();
            }
        });
    }
}
