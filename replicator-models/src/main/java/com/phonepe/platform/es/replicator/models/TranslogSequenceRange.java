package com.phonepe.platform.es.replicator.models;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TranslogSequenceRange {

    private String indexName;
    private int shardId;
    private long fromSeqNo;
    private long toSeqNo;

    private static final String SEPARATOR = "_";

    public String getDocumentId() {
        return indexName + SEPARATOR + shardId + SEPARATOR + fromSeqNo + SEPARATOR + toSeqNo;
    }

    public static TranslogSequenceRange fromDocumentId(String documentId) {
        if (documentId == null) {
            throw new IllegalArgumentException("Document ID cannot be null");
        } else {
            int toSeqNoSep = documentId.lastIndexOf(SEPARATOR);
            int fromSeqNoSep = toSeqNoSep == -1 ? -1 : documentId.lastIndexOf(SEPARATOR, toSeqNoSep - 1);
            int shardIdSep = fromSeqNoSep == -1 ? -1 : documentId.lastIndexOf(SEPARATOR, fromSeqNoSep - 1);

            if (shardIdSep <= 0) {
                throw new IllegalArgumentException("Invalid document ID format: " + documentId);
            } else {
                return TranslogSequenceRange.builder()
                        .indexName(documentId.substring(0, shardIdSep))
                        .shardId(Integer.parseInt(documentId.substring(shardIdSep + 1, fromSeqNoSep)))
                        .fromSeqNo(Long.parseLong(documentId.substring(fromSeqNoSep + 1, toSeqNoSep)))
                        .toSeqNo(Long.parseLong(documentId.substring(toSeqNoSep + 1)))
                        .build();
            }
        }
    }
}