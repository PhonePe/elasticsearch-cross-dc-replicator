package com.phonepe.plaftorm.es.replicator.commons;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;


@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class EsClientConfiguration {
    private boolean embedded = false;
    private String cluster;
    private List<String> hosts;
    private int port;
    private String userName;
    private String password;
    private boolean secure;
}
