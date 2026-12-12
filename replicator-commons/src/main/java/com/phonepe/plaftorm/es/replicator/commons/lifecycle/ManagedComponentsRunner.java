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

package com.phonepe.plaftorm.es.replicator.commons.lifecycle;

import com.google.inject.Injector;
import com.phonepe.platform.es.replicator.models.exceptions.ReplicatorError;
import lombok.extern.slf4j.Slf4j;
import lombok.val;
import org.reflections.Reflections;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;

@Slf4j
public class ManagedComponentsRunner {

    private final String handlerPackage;
    private final List<ManagedLifecycle> managedInstances = new ArrayList<>();

    private final ExecutorService executorService;

    private final Injector injector;

    public ManagedComponentsRunner(Injector injector, String handlerPackage) {
        this.handlerPackage = handlerPackage;
        this.injector = injector;
        this.executorService = Executors.newCachedThreadPool();
    }

    private void discover() {
        Reflections reflections = new Reflections(handlerPackage);
        Set<Class<? extends ManagedLifecycle>> subTypes = reflections.getSubTypesOf(ManagedLifecycle.class);

        subTypes.forEach(subType -> manage(injector.getInstance(subType)));
        log.info("Discovered instances {}", managedInstances);
    }

    private void startAll() {
        val futures = managedInstances.stream()
                .map(this::startInstance)
                .collect(Collectors.toList());

        futures.forEach(future -> {
            try {
                future.get();
            } catch (InterruptedException | ExecutionException e) {
                log.error("Error starting/executing managed instance", e);
                throw ReplicatorError.propagate(e);
            }
        });
    }

    private Future<?> startInstance(final ManagedLifecycle instance) {
        return executorService.submit(() -> {
            log.info("Starting: {}", instance.getClass()
                    .getSimpleName());
            try {
                instance.start();
            } catch (Exception e) {
                throw new ManagedComponentExecutionError("Unable to start " + instance.getClass().getSimpleName(), e);
            }
        });
    }

    private void stopAll() {
        managedInstances.forEach(instance -> {
            try {
                log.info("Stopping {}", instance.getClass().getSimpleName());
                instance.stop();
            } catch (Exception e) {
                throw new ManagedComponentExecutionError("Error stopping instance " + instance.getClass().getSimpleName(), e);
            }
        });
    }

    public void start() {
        discover();
        log.info("Starting these managed instances {}", this.managedInstances);
        startAll();
        log.info("Started all managed services");
    }

    public void stop() {
        stopAll();
        log.info("Stopped all managed services");
        if (!executorService.isShutdown()) {
            log.info("Shutting down thread pool running managed instances");
            executorService.shutdownNow();
        }
    }

    public void manage(ManagedLifecycle managed) {
        this.managedInstances.add(managed);
    }
}
