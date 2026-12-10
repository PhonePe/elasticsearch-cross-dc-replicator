package com.phonepe.platform.es.replicator.models.exceptions;

import lombok.Getter;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class ReplicatorError extends RuntimeException {
    @Getter
    private final ReplicatorErrorCode errorCode;
    @Getter
    private final transient Map<String, Object> context;
    @Getter
    private final transient String parsedMessage;

    public ReplicatorError(ReplicatorErrorCode errorCode, Map<String, Object> context) {
        super(ErrorUtils.message(errorCode, context));
        this.errorCode = errorCode;
        this.context = context;
        this.parsedMessage = super.getMessage();
    }

    public ReplicatorError(ReplicatorErrorCode errorCode, String message, Throwable e, Map<String, Object> context) {
        super(message, e);
        this.errorCode = errorCode;
        this.context = context;
        this.parsedMessage = ErrorUtils.message(errorCode, context);
    }

    public ReplicatorError(ReplicatorErrorCode errorCode, String message, Map<String, Object> context) {
        super(message);
        this.errorCode = errorCode;
        this.context = context;
        this.parsedMessage = ErrorUtils.message(errorCode, context);
    }

    public ReplicatorError(ReplicatorErrorCode errorCode, Throwable e, Map<String, Object> context) {
        super(ErrorUtils.message(errorCode, context), e);
        this.errorCode = errorCode;
        this.context = context;
        this.parsedMessage = super.getMessage();
    }

    public static ReplicatorError raise(ReplicatorErrorCode errorCode) {
        return new ReplicatorError(errorCode, Collections.emptyMap());
    }

    public static ReplicatorError raise(ReplicatorErrorCode errorCode, Map<String, Object> context) {
        return new ReplicatorError(errorCode, context);
    }

    public static ReplicatorError raise(ReplicatorErrorCode errorCode, Exception e) {
        return new ReplicatorError(errorCode, e, Collections.emptyMap());
    }

    public static ReplicatorError propagate(Throwable e) {
        if (e instanceof ReplicatorError) {
            return (ReplicatorError) e;
        }
        return new ReplicatorError(ReplicatorErrorCode.INTERNAL_SERVER_ERROR, e.getMessage(), e, new HashMap<>());
    }

    public static ReplicatorError propagate(Throwable e, Map<String, Object> context) {
        if (e instanceof ReplicatorError) {
            return (ReplicatorError) e;
        }
        return new ReplicatorError(ReplicatorErrorCode.INTERNAL_SERVER_ERROR, e.getMessage(), e, context);
    }

    public static ReplicatorError propagate(String message, Throwable e) {
        if (e instanceof ReplicatorError) {
            return (ReplicatorError) e;
        }
        return new ReplicatorError(ReplicatorErrorCode.INTERNAL_SERVER_ERROR, message + " Error:" + e.getMessage(), e, Collections.emptyMap());
    }

    public static ReplicatorError propagate(ReplicatorErrorCode errorCode, Throwable e) {
        if (e instanceof ReplicatorError) {
            return (ReplicatorError) e;
        }
        return new ReplicatorError(errorCode, " Error:" + e.getMessage(), e, Collections.emptyMap());
    }
}
