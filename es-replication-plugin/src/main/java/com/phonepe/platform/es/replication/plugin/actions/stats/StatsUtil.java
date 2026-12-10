package com.phonepe.platform.es.replication.plugin.actions.stats;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class StatsUtil {

    public static long safeGetLong(AtomicLong value) {
        return value != null ? value.get() : 0;
    }

    public static float safeGetFloat(AtomicReference<Float> value){
        return value != null ? value.get() : 0.0F;
    }

}
