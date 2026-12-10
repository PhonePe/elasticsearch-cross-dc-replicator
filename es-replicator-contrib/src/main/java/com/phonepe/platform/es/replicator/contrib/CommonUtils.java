package com.phonepe.platform.es.replicator.contrib;

import lombok.experimental.UtilityClass;
import lombok.val;

import java.util.Collections;
import java.util.List;

@UtilityClass
public class CommonUtils {
    public static <T> List<T> sublist(final List<T> list, int start, int size) {
        if(list == null || list.isEmpty()) {
            return Collections.emptyList();
        }
        val listSize = list.size();
        if(listSize  < start + 1) {
            return Collections.emptyList();
        }
        val end  = Math.min(listSize, start + size);
        return list.subList(start, end);
    }
}
