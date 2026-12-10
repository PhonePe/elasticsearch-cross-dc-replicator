package com.phonepe.platform.es.replicator.models.changes;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class LargeTranslogMetadata {
    String largeTranslogDocumentId;
    long translogSizeInBytes;
}


