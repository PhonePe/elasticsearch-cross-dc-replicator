package com.phonepe.plaftorm.es.replicator.commons.config;

import java.util.List;

import javax.validation.constraints.NotEmpty;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;

@Data
@NoArgsConstructor
@SuperBuilder
public class IndexPatternFilterConfig {

    @NotEmpty(message = "pattern must be provided and contain at least one entry")
    private List<String> pattern;

    @NotEmpty(message = "excludePatterns must be provided and contain at least one entry")
    private List<String> excludePatterns;
}


