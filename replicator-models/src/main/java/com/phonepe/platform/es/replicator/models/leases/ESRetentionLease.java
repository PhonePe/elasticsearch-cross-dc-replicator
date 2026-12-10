package com.phonepe.platform.es.replicator.models.leases;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class ESRetentionLease {

    private String leaseId;
    private Long retainingSeqNo;
    private Long timestamp;
    private String source;
    private Long localCheckpoint;
}
