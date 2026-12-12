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

package com.phonepe.plaftorm.es.replicator.commons;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
public abstract class AbstractTask implements Task {
    private final String id;

    private final AtomicBoolean stopped = new AtomicBoolean();
    private final AtomicBoolean cancelled = new AtomicBoolean();

    protected AbstractTask(String id) {
        this.id = id;
    }
    @Override
    public String id() {
        return this.id;
    }

    @Override
    public void cancel() {
        this.cancelled.set(true);
    }

    @Override
    public void start() throws Exception {
        if (this.cancelled.get()) {
            log.error("Task already cancelled. Can not start {}", id());
            return;
        }
        stopped.set(false);
        execute();
    }

    @Override
    public void stop() throws Exception {
        this.stopped.set(true);
    }
}
