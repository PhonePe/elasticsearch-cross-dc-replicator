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

package com.phonepe.platform.es.replication.plugin.actions.metadata.mappings;

import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.master.AcknowledgedResponse;

public class UpdateMappingAction extends ActionType<AcknowledgedResponse> {
    public static final UpdateMappingAction INSTANCE = new UpdateMappingAction();
    public static final String ACTION_NAME = "indices:admin/write/metadata/mapping/apply";

    public UpdateMappingAction() {
        super(ACTION_NAME, AcknowledgedResponse::readFrom);
    }
}
