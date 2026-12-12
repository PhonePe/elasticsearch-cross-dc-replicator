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
import com.phonepe.platform.es.replicator.contrib.CommonUtils;
import org.apache.curator.framework.CuratorFramework;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.data.Stat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Answers;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ZkUtilsTest {

    @Mock(answer = Answers.RETURNS_DEEP_STUBS)
    private CuratorFramework curatorFramework;

    @Mock
    private ObjectMapper mapper;

    private static final String PATH = "/test/path";

    @Test
    void testSetNodeData_Success() throws Exception {
        Object testObj = new Object();
        byte[] testBytes = "data".getBytes();

        when(mapper.writeValueAsBytes(testObj)).thenReturn(testBytes);
        when(curatorFramework.create()
                .orSetData()
                .creatingParentContainersIfNeeded()
                .forPath(eq(PATH), eq(testBytes)))
                .thenReturn(PATH);

        assertTrue(ZkUtils.setNodeData(curatorFramework, PATH, mapper, testObj),
                "Should return true when write succeeds");
    }

    @Test
    void testSetNodeData_ThrowsException_ReturnsFalse() throws Exception {
        Object testObj = new Object();

        when(mapper.writeValueAsBytes(testObj)).thenThrow(new RuntimeException("JSON Error"));

        assertFalse(ZkUtils.setNodeData(curatorFramework, PATH, mapper, testObj),
                "Should return false when an exception occurs");
    }

    @Test
    void testExists_NodeExists_ReturnsTrue() throws Exception {
        when(curatorFramework.checkExists().forPath(PATH)).thenReturn(new Stat());

        assertTrue(ZkUtils.exists(curatorFramework, PATH),
                "Should return true when checkExists returns a Stat object");
    }

    @Test
    void testExists_NodeDoesNotExist_ReturnsFalse() throws Exception {
        when(curatorFramework.checkExists().forPath(PATH)).thenReturn(null);

        assertFalse(ZkUtils.exists(curatorFramework, PATH),
                "Should return false when checkExists returns null");
    }

    @Test
    void testExists_ThrowsException_ReturnsFalse() throws Exception {
        when(curatorFramework.checkExists().forPath(PATH)).thenThrow(new RuntimeException("ZK Error"));

        assertFalse(ZkUtils.exists(curatorFramework, PATH),
                "Should return false when an exception occurs");
    }

    @Test
    void testReadChildrenNodes_Success() throws Exception {
        List<String> rawChildren = Arrays.asList("node1", "node2", "node3");
        List<String> sublistedChildren = Arrays.asList("NODE1", "NODE2");

        when(curatorFramework.getChildren().forPath(PATH)).thenReturn(rawChildren);

        Function<String, String> nodeReader = String::toUpperCase;

        try (MockedStatic<CommonUtils> commonUtilsMock = mockStatic(CommonUtils.class)) {
            commonUtilsMock.when(() -> CommonUtils.sublist(anyList(), eq(0), eq(2)))
                    .thenReturn(sublistedChildren);

            List<String> result = ZkUtils.readChildrenNodes(curatorFramework, PATH, 0, 2, nodeReader);

            assertEquals(2, result.size());
            assertEquals("NODE1", result.get(0));
            assertEquals("NODE2", result.get(1));
        }
    }

    @Test
    void testReadChildrenNodes_EmptyChildren() throws Exception {
        when(curatorFramework.getChildren().forPath(PATH)).thenReturn(Collections.emptyList());

        List<String> result = ZkUtils.readChildrenNodes(curatorFramework, PATH, 0, 10, String::toUpperCase);

        assertTrue(result.isEmpty(), "Should return empty list when no children exist");
    }

    @Test
    void testReadChildrenNodes_ThrowsNoNodeException_ReturnsEmptyList() throws Exception {
        when(curatorFramework.getChildren().forPath(PATH)).thenThrow(new KeeperException.NoNodeException());

        List<String> result = ZkUtils.readChildrenNodes(curatorFramework, PATH, 0, 10, String::toUpperCase);

        assertTrue(result.isEmpty(), "Should return empty list when NoNodeException is thrown");
    }

    @Test
    void testReadChildrenNodes_ThrowsOtherKeeperException_ReturnsEmptyList() throws Exception {
        when(curatorFramework.getChildren().forPath(PATH)).thenThrow(new KeeperException.ConnectionLossException());

        List<String> result = ZkUtils.readChildrenNodes(curatorFramework, PATH, 0, 10, String::toUpperCase);

        assertTrue(result.isEmpty(), "Should return empty list when other KeeperException is thrown");
    }

    @Test
    void testReadNodeData_NoFilter_Success() throws Exception {
        byte[] testBytes = "data".getBytes();
        String expectedObject = "ParsedData";

        when(curatorFramework.getData().forPath(PATH)).thenReturn(testBytes);
        when(mapper.readValue(testBytes, String.class)).thenReturn(expectedObject);

        String result = ZkUtils.readNodeData(curatorFramework, PATH, mapper, String.class);

        assertEquals(expectedObject, result);
    }

    @Test
    void testReadNodeData_WithFilter_Passes_ReturnsObject() throws Exception {
        byte[] testBytes = "data".getBytes();
        String expectedObject = "ValidData";

        when(curatorFramework.getData().forPath(PATH)).thenReturn(testBytes);
        when(mapper.readValue(testBytes, String.class)).thenReturn(expectedObject);

        String result = ZkUtils.readNodeData(curatorFramework, PATH, mapper, String.class, val -> val.startsWith("Valid"));

        assertEquals(expectedObject, result);
    }

    @Test
    void testReadNodeData_WithFilter_Fails_ReturnsNull() throws Exception {
        byte[] testBytes = "data".getBytes();
        String expectedObject = "InvalidData";

        when(curatorFramework.getData().forPath(PATH)).thenReturn(testBytes);
        when(mapper.readValue(testBytes, String.class)).thenReturn(expectedObject);

        String result = ZkUtils.readNodeData(curatorFramework, PATH, mapper, String.class, val -> val.startsWith("Valid"));

        assertNull(result, "Should return null when the filter test fails");
    }

    @Test
    void testReadNodeData_ThrowsNoNodeException_ReturnsNull() throws Exception {
        when(curatorFramework.getData().forPath(PATH)).thenThrow(new KeeperException.NoNodeException());

        String result = ZkUtils.readNodeData(curatorFramework, PATH, mapper, String.class);

        assertNull(result, "Should return null when NoNodeException is thrown");
    }

    @Test
    void testReadNodeData_ThrowsOtherKeeperException_ThrowsNodeDataReadException() throws Exception {
        when(curatorFramework.getData().forPath(PATH)).thenThrow(new KeeperException.BadVersionException());

        assertThrows(ZkUtils.NodeDataReadException.class,
                () -> ZkUtils.readNodeData(curatorFramework, PATH, mapper, String.class));
    }

    @Test
    void testReadNodeData_ThrowsGenericException_ThrowsNodeDataReadException() throws Exception {
        byte[] testBytes = "data".getBytes();
        when(curatorFramework.getData().forPath(PATH)).thenReturn(testBytes);
        when(mapper.readValue(testBytes, String.class)).thenThrow(new RuntimeException("JSON Parse Error"));

        assertThrows(ZkUtils.NodeDataReadException.class,
                () -> ZkUtils.readNodeData(curatorFramework, PATH, mapper, String.class));
    }
}