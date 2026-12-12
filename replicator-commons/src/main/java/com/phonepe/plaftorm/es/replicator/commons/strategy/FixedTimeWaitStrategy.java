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

package com.phonepe.plaftorm.es.replicator.commons.strategy;

import org.apache.commons.lang3.RandomUtils;

public class FixedTimeWaitStrategy implements PollWaitStrategy {

    private final FixedTimeWaitPollConfig config;
    private final Sleeper sleeper;

    public FixedTimeWaitStrategy(FixedTimeWaitPollConfig config) {
        this(config, Sleeper.DEFAULT);
    }

    public FixedTimeWaitStrategy(FixedTimeWaitPollConfig config, Sleeper sleeper) {
        this.config = config;
        this.sleeper = sleeper;
    }

    @Override
    public void waitForNextPoll() throws InterruptedException {
        sleeper.sleep(config.getMinSleepTimeInMs() + RandomUtils.nextInt(0, config.getJitterInMs())); //NOSONAR - jitter for scheduling delay, not security-sensitive
    }

    @Override
    public void waitForNextPoll(final int workCount) throws InterruptedException {
        waitForNextPoll();
    }

    @Override
    public void waitForNextPollOnException(final int consecutiveFailures) throws InterruptedException {
        waitForNextPoll();
    }
}
