/*
 *  Copyright (c) 2024 Original Author(s), PhonePe India Pvt. Ltd.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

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