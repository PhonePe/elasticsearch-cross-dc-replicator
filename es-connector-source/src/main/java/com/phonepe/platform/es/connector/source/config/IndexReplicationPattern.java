package com.phonepe.platform.es.connector.source.config;


import java.util.ArrayList;
import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Builder.Default;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class IndexReplicationPattern {

    private List<String> pattern;
    @Default
    private List<String> excludePatterns = new ArrayList<>();
}
