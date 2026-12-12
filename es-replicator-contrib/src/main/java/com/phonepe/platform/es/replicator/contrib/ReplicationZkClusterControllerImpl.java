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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Inject;
import com.phonepe.plaftorm.es.replicator.commons.cluster.ReplicationClusterController;
import com.phonepe.platform.es.replicator.models.cluster.ReplicatorClusterInfo;
import com.phonepe.platform.es.replicator.contrib.zookeeper.ZkUtils;
import com.phonepe.platform.es.replicator.models.replication.ReplicationAction;
import com.phonepe.platform.es.replicator.models.replication.ReplicationCommand;
import com.phonepe.platform.es.replicator.models.replication.ReplicationCommandExecutionStatus;
import lombok.extern.slf4j.Slf4j;
import lombok.val;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.cache.ChildData;

import javax.inject.Named;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

@Slf4j
public class ReplicationZkClusterControllerImpl implements ReplicationClusterController {
    private static final String REPLICATION_COMMAND_PATH = "/es/replication/cluster/%s/controller/%s";
    private final CuratorFramework curatorFramework;
    private final ObjectMapper mapper;

    private final ReplicatorClusterInfo replicatorClusterInfo;

    private final AtomicReference<ReplicationCommand> lastCommand;

    private final ScheduledExecutorService executorService;
    private ScheduledFuture<?> commandChangeJobFuture;

    private final CopyOnWriteArrayList<Consumer<ReplicationCommand>> commandListeners;

    @Inject
    public ReplicationZkClusterControllerImpl(@Named("kfkCurator") final CuratorFramework curatorFramework,
                                              final ObjectMapper mapper,
                                              final ReplicatorClusterInfo replicatorClusterInfo) {
        this.replicatorClusterInfo = replicatorClusterInfo;
        this.curatorFramework = curatorFramework;
        this.lastCommand = new AtomicReference<>();
        this.executorService = Executors.newSingleThreadScheduledExecutor();
        this.mapper = mapper;
        this.commandListeners = new CopyOnWriteArrayList<>();
    }

    private void poll() {
        val command = ZkUtils.readNodeData(curatorFramework, getCommandZkPath(), mapper, ReplicationCommand.class);

        if (!Objects.equals(lastCommand.get(), command)) {
            log.info("Command data changed: {}", command);
            lastCommand.set(command);

            commandListeners.forEach(listener -> listener.accept(command));
        }
    }

    @Override
    public ReplicationCommandExecutionStatus execute(final ReplicationCommand command) {
        return ReplicationCommandExecutionStatus.builder()
                .accepted(ZkUtils.setNodeData(curatorFramework, getCommandZkPath(), mapper, command))
                .build();
    }

    @Override
    public void registerCommandHandler(final Consumer<ReplicationCommand> stateChangeListener) {
        commandListeners.add(stateChangeListener);
    }

    @Override
    public ReplicationAction getReplicationStatus() {
        ReplicationCommand command = ZkUtils.readNodeData(curatorFramework, getCommandZkPath(), mapper, ReplicationCommand.class);

        return command.getState();
    }

    @Override
    public void start() {
        this.commandChangeJobFuture = executorService.scheduleWithFixedDelay(this::poll, 3, 3, TimeUnit.SECONDS);
    }

    @Override
    public void stop() {
        this.commandChangeJobFuture.cancel(true);
        this.executorService.shutdownNow();
    }

    private String getCommandZkPath() {
        return String.format(REPLICATION_COMMAND_PATH, replicatorClusterInfo.getClusterId(), replicatorClusterInfo.getRole().name().toLowerCase());
    }
}
