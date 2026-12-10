package com.phonepe.platform.es.replicator.models.checkpoint;

import lombok.Value;


@Value
public class ShardLagTracker {

    long targetSeqNo;
    long startedAtMillis;
}

