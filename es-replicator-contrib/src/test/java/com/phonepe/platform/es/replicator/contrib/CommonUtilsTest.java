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

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CommonUtilsTest {


    @Test
    void testSublist() {
        // Test a case where the list is null
        List<String> result = CommonUtils.sublist(null, 0, 5);
        assertTrue(result.isEmpty());

        // Test a case where the list is empty
        result = CommonUtils.sublist(Collections.emptyList(), 0, 5);
        assertTrue(result.isEmpty());

        // Test a case where start is greater than the list size
        List<String> list = Arrays.asList("a", "b", "c");
        result = CommonUtils.sublist(list, 3, 5);
        assertTrue(result.isEmpty());

        // Test a case where the size is greater than the list size
        result = CommonUtils.sublist(list, 0, 5);
        assertEquals(3, result.size());
        assertEquals(list, result);

        // Test a case where start and size are both valid
        result = CommonUtils.sublist(list, 1, 1);
        assertEquals(1, result.size());
        assertEquals(Collections.singletonList("b"), result);
    }
}