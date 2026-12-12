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

package com.phonepe.platform.es.replicator.contrib;

import com.phonepe.plaftorm.es.replicator.commons.cluster.LeaderElector;
import io.appform.signals.signals.ConsumingSyncSignal;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.leader.*;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

@Slf4j
public class ZkLeaderElector implements LeaderElector {

    private final LeaderSelector latch;

    private Runnable onLeadershipAcquiredCallback;

    private Runnable onNotALeaderCallback;

    private final ZkLeadershipListener listener;

    private final ConsumingSyncSignal<Boolean> leadershipStateChanged = new ConsumingSyncSignal<>();

    private final String electionPath;

    public ZkLeaderElector(@NonNull final String clientId, final CuratorFramework curatorFramework) {
        electionPath = "/leader/" + clientId;
        this.listener = new ZkLeadershipListener();

        this.latch = new LeaderSelector(curatorFramework, electionPath, listener);
        latch.autoRequeue();

        this.leadershipStateChanged.connect(state -> {
            if (Boolean.TRUE.equals(state) && onLeadershipAcquiredCallback != null) {
                log.info("Acquired leadership at path: {}", electionPath);
                onLeadershipAcquiredCallback.run();
            }

            if (Boolean.FALSE.equals(state) && onNotALeaderCallback != null) {
                log.info("Leadership gone {}", electionPath);
                onNotALeaderCallback.run();
            }
        });
    }

    @Override
    public void onLeadershipAcquired(final Runnable onLeadershipAcquiredCallback) {
        this.onLeadershipAcquiredCallback = onLeadershipAcquiredCallback;
    }

    @Override
    public void onNotALeader(final Runnable onNotALeaderCallback) {
        this.onNotALeaderCallback = onNotALeaderCallback;
    }

    @Override
    public void start() {
        latch.start();
        log.info("Started leader elector {}", electionPath);
    }

    @Override
    public void stop() {
        listener.stop();
        latch.close();
    }

    private final class ZkLeadershipListener extends LeaderSelectorListenerAdapter {
        private final AtomicBoolean stopped = new AtomicBoolean();
        private final Lock stopLock = new ReentrantLock();
        private final Condition stopCondition = stopLock.newCondition();

        @Override
        public void takeLeadership(final CuratorFramework curatorFramework) throws Exception {
            stopLock.lock();
            leadershipStateChanged.dispatch(true);

            try {
                while (!stopped.get()) {
                    stopCondition.await();
                }
            }
            catch (InterruptedException e) {
                log.warn("Leadership interrupted...");
                Thread.currentThread().interrupt();
            }
            finally {
                stopLock.unlock();
            }

            leadershipStateChanged.dispatch(false);
        }

        public void stop() {
            stopLock.lock();
            try {
                stopped.set(true);
                stopCondition.signalAll();
            }
            finally {
                stopLock.unlock();
            }
        }
    }
}
