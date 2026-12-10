package com.phonepe.platform.es.replicator.models.events.models;

import lombok.Builder;
import lombok.Data;

@Data
@Builder
public class ShutdownEvent {
    private EventType eventType;
    private int activeTaskCount;
    private String message;
}

