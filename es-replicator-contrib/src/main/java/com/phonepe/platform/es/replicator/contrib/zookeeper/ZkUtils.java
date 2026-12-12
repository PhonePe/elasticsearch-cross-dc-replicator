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

package com.phonepe.platform.es.replicator.contrib.zookeeper;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.experimental.UtilityClass;
import lombok.extern.slf4j.Slf4j;
import lombok.val;
import org.apache.curator.framework.CuratorFramework;
import org.apache.zookeeper.KeeperException;

import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static com.phonepe.platform.es.replicator.contrib.CommonUtils.sublist;

/**
 *
 */
@UtilityClass
@Slf4j
public class ZkUtils {
    public static boolean setNodeData(
            CuratorFramework curatorFramework,
            String path,
            ObjectMapper mapper, Object object) {
        try {
            curatorFramework.create()
                    .orSetData()
                    .creatingParentContainersIfNeeded()
                    .forPath(path, mapper.writeValueAsBytes(object));
            return true;
        }
        catch (Exception e) {
            log.error("Error writing node data for {}", path, e);
        }

        return false;
    }

    public static boolean exists(
            CuratorFramework curatorFramework,
            String path) {
        try {
            return null != curatorFramework.checkExists().forPath(path);
        }
        catch (Exception e) {
            log.error("Error checking node data for {}", path, e);
        }
        return false;
    }

    public static <T> List<T> readChildrenNodes(
            CuratorFramework curatorFramework,
            String parentPath,
            int start,
            int size,
            Function<String, T> nodeReader) throws Exception {
        try {
            val nodes = curatorFramework.getChildren()
                    .forPath(parentPath)
                    .stream()
                    .map(nodeReader)
                    .filter(Objects::nonNull)
                    .collect(Collectors.toList());
            if(nodes.isEmpty()) {
                return nodes;
            }
            return sublist(nodes, start, size);
        }
        catch (KeeperException e) {
            if(!e.code().equals(KeeperException.Code.NONODE)) {
                log.error("ZK Error reading {} : {}", parentPath, e.getMessage());
            }
        }
        return Collections.emptyList();
    }

    public static <T> T readNodeData(
        CuratorFramework curatorFramework,
        String path,
        ObjectMapper mapper,
        Class<T> clazz) {
        return readNodeData(curatorFramework, path, mapper, clazz, x -> true);
    }

    public static <T> T readNodeData(
            CuratorFramework curatorFramework,
            String path,
            ObjectMapper mapper,
            Class<T> clazz,
            Predicate<T> filter) {
        try {
            val value = mapper.readValue(curatorFramework.getData().forPath(path), clazz);
            return (null != value && filter.test(value)) ? value : null;
        } catch (KeeperException ke) {
            if (ke.code() != KeeperException.Code.NONODE) {
                log.error("Error reading node data: {}", path, ke);
                throw new NodeDataReadException(ke);
            }
        } catch (Exception e) {
            log.error("Error reading node data: {}", path, e);
            throw new NodeDataReadException(e);
        }
        return null;
    }

    static class NodeDataReadException extends RuntimeException {
        public NodeDataReadException(Throwable throwable) {
            super(throwable);
        }
    }
}
