package com.phonepe.plaftorm.es.replicator.commons.job;

import lombok.Value;

/**
 *
 */
@Value
public class JobExecutionResult <T> {
    Job<T> job;
    T result;
    Throwable failure;
    boolean cancelled;
}
