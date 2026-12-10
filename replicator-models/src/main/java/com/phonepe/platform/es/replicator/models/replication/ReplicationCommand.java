package com.phonepe.platform.es.replicator.models.replication;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Date;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class ReplicationCommand {
    ReplicationAction state;

    Date updatedAt;
}
