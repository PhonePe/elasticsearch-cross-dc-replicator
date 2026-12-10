package com.phonepe.platform.es.connector.source.config;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class TranslogBatchFragmentationConfig {
    private boolean enabled;
    private long maxFragmentSizeInBytes;
}
