package com.phonepe.platform.es.replicator.contrib;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.experimental.UtilityClass;

import java.io.IOException;

@UtilityClass
public class SerDe {
    public <T> T readValue(ObjectMapper mapper, byte[] src, Class<T> valueType) {
        try {
            return mapper.readValue(src, valueType);
        } catch (IOException e) {
            throw new DeserializationException(e);
        }
    }

    static class DeserializationException extends RuntimeException {
        public DeserializationException(Throwable throwable) {
            super(throwable);
        }
    }
}
