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

package com.phonepe.platform.es.connector.source.checkpoint.config;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.phonepe.platform.es.connector.source.checkpoint.CheckpointFlushStrategyType;
import com.phonepe.platform.es.connector.source.checkpoint.config.impl.AlwaysCheckpointFlushStrategyConfig;
import com.phonepe.platform.es.connector.source.checkpoint.config.impl.FlushPeriodicallyStrategyConfig;
import com.phonepe.platform.es.connector.source.checkpoint.config.impl.NOOPCheckpointFlushStrategyConfig;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, include = JsonTypeInfo.As.EXISTING_PROPERTY, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = FlushPeriodicallyStrategyConfig.class, name = "PERIODIC"),
        @JsonSubTypes.Type(value = NOOPCheckpointFlushStrategyConfig.class, name = "NOOP"),
        @JsonSubTypes.Type(value = NOOPCheckpointFlushStrategyConfig.class, name = "ALWAYS"),
})
public interface ReplicationCheckpointFlushStrategyConfig {
    CheckpointFlushStrategyType type();

    <T> T accept(Visitor<T> visitor);

    interface Visitor<T> {
        T visit(FlushPeriodicallyStrategyConfig config);

        T visit(NOOPCheckpointFlushStrategyConfig config);

        T visit(AlwaysCheckpointFlushStrategyConfig config);
    }
}
