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