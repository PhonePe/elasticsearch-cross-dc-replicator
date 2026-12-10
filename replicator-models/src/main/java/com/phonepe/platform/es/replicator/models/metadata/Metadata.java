package com.phonepe.platform.es.replicator.models.metadata;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.phonepe.platform.es.replicator.models.metadata.impl.IndexMetadata;
import lombok.Getter;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, include = JsonTypeInfo.As.EXISTING_PROPERTY, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = IndexMetadata.class, name = "INDEX"),
})
@Getter
@JsonIgnoreProperties(ignoreUnknown = true)
public abstract class Metadata {
    private final MetadataType type;

    protected Metadata(final MetadataType type) {
        this.type = type;
    }

    public abstract <T> T accept(MetadataVisitor<T> visitor);
}
