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

package com.phonepe.platform.es.replicator.models;

import lombok.experimental.UtilityClass;
import lombok.val;

import java.util.Arrays;
import java.util.stream.Collectors;

@UtilityClass
public class SizeEstimationUtil {
    public static int computeBaseSize(Class<?> klass) {
        val fields = Arrays.stream(klass.getDeclaredFields())
                .filter(f -> f.isAnnotationPresent(SerializableField.class))
                .collect(Collectors.toSet());

        int size = fields.stream().mapToInt(field -> field.getName().length() + 3).sum(); // two quotes around the field names and a colon
        size += (fields.size() - 1); // commas required

        return size + 2 ; // two start and end parentheses
    }
}
