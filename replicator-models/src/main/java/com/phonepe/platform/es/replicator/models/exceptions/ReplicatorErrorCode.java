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

import lombok.AllArgsConstructor;
import lombok.Getter;

@AllArgsConstructor
public enum ReplicatorErrorCode {

    SUCCESS(0, "Success", 200),

    /* 1xxx for internal errors */
    INTERNAL_SERVER_ERROR(1000, "Internal Server Error", 500),
    WEB_APP_ERROR(1001, "Internal Web App Error", 500),
    JSON_SER_ERROR(1002, "Internal serialization Error", 500),
    JSON_DESER_ERROR(1003, "Internal deserialization Error", 500),

    METADATA_HANDLER_STOP_ERROR(1004, "Error while stopping metadata handler", 500),
    METADATA_HANDLER_START_ERROR(1005, "Error while starting metadata handler", 500),

    REPLICATION_TASK_START_ERROR(1006, "Error while starting replication task", 500),
    REPLICATION_TASK_STOP_ERROR(1007, "Error while stopping replication task ", 500),
    INDEX_CREATION_ERROR(1008, "Error while stopping replication task ", 500),

    /* 2xxx for auth and permissions */
    AUTH_ERROR(2000, "Authorization Error", 401),
    FORBIDDEN_ERROR(2001, "Forbidden Error", 403),
    OPERATION_NOT_ALLOWED(2002, "Operation is not allowed", 404),

    /* 3xxx for validation */
    WRONG_INPUT_ERROR(3000, "Invalid Input", 400),

    /* 5xxx for start-up errors */
    INIT_ERROR(5000, "Unable to initialize", 500),

    ;

    @Getter
    private final int code;
    @Getter
    private final String message;
    @Getter
    private final int httpStatusCode;
}
