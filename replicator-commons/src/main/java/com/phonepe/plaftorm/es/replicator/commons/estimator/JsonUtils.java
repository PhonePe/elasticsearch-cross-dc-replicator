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

package com.phonepe.plaftorm.es.replicator.commons.estimator;

import com.phonepe.platform.es.replicator.models.SerializedTranslog;
import com.phonepe.platform.es.replicator.models.SizeEstimationUtil;
import lombok.experimental.UtilityClass;

@UtilityClass
public class JsonUtils {
    private static final int EMPTY_SERIALIZED_JSON_SIZE = SizeEstimationUtil.computeBaseSize(SerializedTranslog.class);

    public int getSerializeSize(SerializedTranslog translog) {
        return EMPTY_SERIALIZED_JSON_SIZE
                + translog.getTranslogBytes().length()
                + String.valueOf(translog.getSeqNo()).length()
                + String.valueOf(translog.getPrimaryTerm()).length()
                + translog.getOpType().length()
                + 4;
    }
}
