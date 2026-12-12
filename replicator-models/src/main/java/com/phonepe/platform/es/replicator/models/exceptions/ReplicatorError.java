/*
 *  Copyright (c) 2024 Original Author(s), PhonePe India Pvt. Ltd.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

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
