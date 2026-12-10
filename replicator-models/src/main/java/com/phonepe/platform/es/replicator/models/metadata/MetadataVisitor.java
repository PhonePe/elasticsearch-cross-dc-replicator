package com.phonepe.platform.es.replicator.models.metadata;

import com.phonepe.platform.es.replicator.models.metadata.impl.IndexMetadata;

public interface MetadataVisitor<R> {
    R visit(IndexMetadata indexMetadata);
}
