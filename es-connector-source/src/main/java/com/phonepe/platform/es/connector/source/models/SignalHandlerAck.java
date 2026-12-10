package com.phonepe.platform.es.connector.source.models;

import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

@Builder
@Value
@Jacksonized
public class SignalHandlerAck {
    String handlerId;
    boolean acknowledged;
}
