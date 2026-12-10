package com.phonepe.platform.es.replication.plugin.injection;

import lombok.experimental.UtilityClass;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.inject.Inject;
import org.elasticsearch.indices.IndicesService;

@UtilityClass
public class Dependencies {

    @Inject
    public static IndicesService indicesService;

    @Inject
    public static ClusterService clusterService;
}
