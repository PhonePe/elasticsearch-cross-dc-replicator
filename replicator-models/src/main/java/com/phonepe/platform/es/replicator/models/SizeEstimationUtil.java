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
