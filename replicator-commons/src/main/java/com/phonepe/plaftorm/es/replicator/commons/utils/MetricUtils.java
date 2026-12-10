package com.phonepe.plaftorm.es.replicator.commons.utils;

import com.codahale.metrics.MetricRegistry;
import lombok.experimental.UtilityClass;

@UtilityClass
public class MetricUtils {
    public String metricName(String prefix, String name, Object... args) {
        return String.format(MetricRegistry.name(prefix, name), args);
    }
}
