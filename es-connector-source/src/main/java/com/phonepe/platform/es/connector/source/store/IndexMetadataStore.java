package com.phonepe.platform.es.connector.source.store;

import com.phonepe.platform.es.replicator.models.EsIndexMetadata;

import java.util.Optional;

public interface IndexMetadataStore {
    void save(EsIndexMetadata indexMetadata);
    Optional<EsIndexMetadata> getByIndexUUID(String indexUUID);
}
