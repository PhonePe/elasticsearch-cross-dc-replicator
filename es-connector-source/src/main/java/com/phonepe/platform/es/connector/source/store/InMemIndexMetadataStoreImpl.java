package com.phonepe.platform.es.connector.source.store;

import com.phonepe.platform.es.replicator.models.EsIndexMetadata;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

public class InMemIndexMetadataStoreImpl implements IndexMetadataStore {
    private final Map<String, EsIndexMetadata> store = new ConcurrentHashMap<>();
    @Override
    public void save(final EsIndexMetadata indexMetadata) {
        store.put(indexMetadata.getIndexUUID(), indexMetadata);
    }

    @Override
    public Optional<EsIndexMetadata> getByIndexUUID(final String indexUUID) {
        return Optional.ofNullable(store.get(indexUUID));
    }
}
