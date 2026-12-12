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

package com.phonepe.plaftorm.es.replicator.commons.estimator;

import com.google.common.annotations.VisibleForTesting;
import com.phonepe.plaftorm.es.replicator.commons.exceptions.TranslogPayloadTooLargeException;
import com.phonepe.platform.es.replicator.models.SerializedTranslog;
import com.phonepe.platform.es.replicator.models.SizeEstimationUtil;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;
import java.util.ArrayList;
import java.util.List;
import lombok.extern.slf4j.Slf4j;


@Slf4j
public class TranslogChangesFragmenter implements MessageFragmenter<TranslogChanges, SerializedTranslog> {
    private static final int TRANSLOG_CHANGES_BASE_SIZE = SizeEstimationUtil.computeBaseSize(TranslogChanges.class);

    private TranslogChanges.TranslogChangesBuilder currentTranslogChangesBuilder;
    private int noOfTranslogs = 0;
    private final long maxSerializedSize;
    private final String indexName;
    private final int shardId;
    private final long sentTimestamp;
    private final long maxSeqNoOfUpdatesOrDeletes;
    private TranslogChanges lastAssembledTranslogs;

    @VisibleForTesting
    int currentSize = 0;


    public TranslogChangesFragmenter(final String indexName,
                                     final int shardId,
                                     final long sentTimestamp,
                                     final long maxSeqNoOfUpdatesOrDeletes,
                                     final long maxSerializedSize) {
        this.indexName = indexName;
        this.shardId = shardId;
        this.sentTimestamp = sentTimestamp;
        this.maxSeqNoOfUpdatesOrDeletes = maxSeqNoOfUpdatesOrDeletes;

        this.maxSerializedSize = maxSerializedSize;

        startNewFragment();
    }

    /**
     * resets the last state so that we can assemble a new fragment
     */
    private void startNewFragment() {
        this.currentTranslogChangesBuilder = TranslogChanges.builder()
                .shardId(shardId)
                .indexName(indexName)
                .connectorSentTimestamp(sentTimestamp)
                .maxSeqNoOfUpdatesOrDeletes(maxSeqNoOfUpdatesOrDeletes);
        this.noOfTranslogs = 0;
        this.currentSize = getEmptyTranslogChangesObjectSize();
    }

    @Override
    public boolean tryAssemble(SerializedTranslog translog) {
        int estimatedSerialized = JsonUtils.getSerializeSize(translog);
        if (currentSize + estimatedSerialized <= maxSerializedSize) { // if the translog fits in the current fragment
            appendTranslog(translog);
            return false;
        } else if (estimatedSerialized > maxSerializedSize) { // if the size exceeds our threshold
            throw new TranslogPayloadTooLargeException(
                    String.format("Translog size(%d) is greater than max size allowed (%d) and can't be fragmented",
                            estimatedSerialized, maxSerializedSize));
        } else {
            // case when the size of the translog doesn't fit in the last fragment
            lastAssembledTranslogs = currentTranslogChangesBuilder.build();
            startNewFragment();
            if (currentSize + estimatedSerialized <= maxSerializedSize) {
                appendTranslog(translog);
            } else {
                throw new TranslogPayloadTooLargeException(String.format(
                        "Translog size (%d) + currentSize (%d) is greater than max size allowed (%d) and can't be fragmented",
                        estimatedSerialized, currentSize, maxSerializedSize));
            }
            // this signifies that a fragment is complete
            return true;
        }
    }

    private void appendTranslog(SerializedTranslog message) {
        currentTranslogChangesBuilder.translog(message);
        currentSize += JsonUtils.getSerializeSize(message);
        if (noOfTranslogs >= 1) {
            currentSize++; // account for the comma
        }
        ++noOfTranslogs;
    }


    public List<TranslogChanges> fragment(List<SerializedTranslog> translogs) {
        List<TranslogChanges> translogChangesList = new ArrayList<>();

        translogs.forEach(translog -> {
            boolean isFragmentComplete = this.tryAssemble(translog);

            if (isFragmentComplete) {
                TranslogChanges assembledChanges = lastAssembledTranslogs;
                if (!assembledChanges.getTranslogs().isEmpty()) {
                    translogChangesList.add(assembledChanges);
                }
            }
        });

        TranslogChanges changes = currentTranslogChangesBuilder.build();
        if (!changes.getTranslogs().isEmpty()) {
            translogChangesList.add(changes);
            log.debug("Assembled translogs count: {} size: {}", changes.getTranslogs().size(), currentSize);
        }

        return translogChangesList;
    }

    /**
     * @return The size of TranslogChanges object containing no Serialized translogs. This is the base size, and
     * we continue to add translogs to this wrapper object as long as the overall size doesn't increase the
     * threshold
     */
    private int getEmptyTranslogChangesObjectSize() {

        return TRANSLOG_CHANGES_BASE_SIZE
                + indexName.length() + 2
                + String.valueOf(shardId).length()
                + 2 // [] for translogs
                + String.valueOf(sentTimestamp).length()
                + String.valueOf(maxSeqNoOfUpdatesOrDeletes).length();
    }
}
