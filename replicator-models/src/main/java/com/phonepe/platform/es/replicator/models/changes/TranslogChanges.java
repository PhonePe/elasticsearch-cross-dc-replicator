package com.phonepe.platform.es.replicator.models.changes;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.phonepe.platform.es.replicator.models.SerializableField;
import com.phonepe.platform.es.replicator.models.SerializedTranslog;
import lombok.*;

import java.util.List;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder(toBuilder = true)
@JsonInclude(JsonInclude.Include.NON_NULL)
public class TranslogChanges {
    public static final String INDEXNAME_FIELD = "indexName";
    public static final String SHARDID_FIELD = "shardId";
    public static final String TRANSLOGS_FIELD = "translogs";
    public static final String CONNECTOR_SENT_TS_FIELD = "connectorSentTimestamp";
    public static final String MAX_SEQNO_FIELD = "maxSeqNoOfUpdatesOrDeletes";
    public static final String LARGE_TRANSLOG_METADATA_FIELD = "largeTranslogMetadata";

    @SerializableField
    String indexName;

    @SerializableField
    int shardId;

    @NonNull
    @Singular
    @SerializableField
    List<SerializedTranslog> translogs;

    @SerializableField
    long connectorSentTimestamp;

    @SerializableField
    long maxSeqNoOfUpdatesOrDeletes;

    LargeTranslogMetadata largeTranslogMetadata;

    public int translogSize() {
        return translogs.stream()
                .map(x -> x.getTranslogBytes().length())
                .reduce(Integer::sum)
                .orElse(0);
    }
}
