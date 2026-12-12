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

package com.phonepe.platform.es.client.parsers;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.phonepe.platform.es.replicator.models.leases.ESRetentionLease;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.InputStream;
import java.util.Optional;

/**
 * Manager for parsing Elasticsearch _stats API response to extract retention lease and checkpoint information
 * from primary shards.
 * Example JSON structure being parsed:
 * {
 *   "indices": {
 *     "index-name": {
 *       "shards": {
 *         "0": [
 *           {
 *             "routing": { "primary": true },
 *             "seq_no": { "local_checkpoint": 12345 },
 *             "retention_leases": {
 *               "leases": [
 *                 { "id": "...", "source": "esr", "retaining_seq_no": 12340, ... }
 *               ]
 *             }
 *           },
 *           { "routing": { "primary": false }, ... },  // Replica 1
 *           { "routing": { "primary": false }, ... }   // Replica 2
 *         ]
 *       }
 *     }
 *   }
 * }
 */
@Slf4j
@RequiredArgsConstructor
public class ShardRetentionLeaseResponseParser {

    private final ObjectMapper objectMapper;

    public Optional<ESRetentionLease> parseRetentionLeaseWithCheckpoint(final InputStream inputStream) throws IOException {
        final JsonNode rootNode = objectMapper.readTree(inputStream);
        final JsonNode indicesNode = rootNode.path("indices");

        if (indicesNode.isMissingNode()) {
            return Optional.empty();
        }

        for (final JsonNode indexNode : indicesNode) {
            final Optional<ESRetentionLease> result = processIndexNode(indexNode);
            if (result.isPresent()) {
                return result;
            }
        }
        return Optional.empty();
    }

    private Optional<ESRetentionLease> processIndexNode(final JsonNode indexNode) {
        final JsonNode shardsNode = indexNode.path("shards");
        if (shardsNode.isMissingNode()) {
            return Optional.empty();
        }

        for (final JsonNode shardCopiesArray : shardsNode) {
            final Optional<ESRetentionLease> result = processShardCopies(shardCopiesArray);
            if (result.isPresent()) {
                return result;
            }
        }
        return Optional.empty();
    }

    private Optional<ESRetentionLease> processShardCopies(final JsonNode shardCopiesArray) {
        if (!shardCopiesArray.isArray()) {
            return Optional.empty();
        }

        for (final JsonNode shardCopy : shardCopiesArray) {
            if (isPrimaryShard(shardCopy)) {
                return extractRetentionLeaseFromPrimary(shardCopy);
            }
        }
        return Optional.empty();
    }

    private boolean isPrimaryShard(final JsonNode shardCopy) {
        return shardCopy.path("routing").path("primary").asBoolean(false);
    }

    private Optional<ESRetentionLease> extractRetentionLeaseFromPrimary(final JsonNode primaryShard) {
        final Long localCheckpoint = extractLocalCheckpoint(primaryShard);
        final ESRetentionLease esrLease = extractEsrLease(primaryShard);

        if (esrLease != null && localCheckpoint != null) {
            esrLease.setLocalCheckpoint(localCheckpoint);
            return Optional.of(esrLease);
        }
        return Optional.empty();
    }

    private Long extractLocalCheckpoint(final JsonNode shardCopy) {
        final JsonNode seqNoNode = shardCopy.path("seq_no");
        final JsonNode checkpointNode = seqNoNode.path("local_checkpoint");

        if (!checkpointNode.isMissingNode() && checkpointNode.isNumber()) {
            return checkpointNode.asLong();
        }

        return null;
    }

    private ESRetentionLease extractEsrLease(final JsonNode shardCopy) {
        final JsonNode leasesNode = shardCopy.path("retention_leases").path("leases");

        if (leasesNode.isMissingNode() || !leasesNode.isArray()) {
            return null;
        }

        for (final JsonNode leaseNode : leasesNode) {
            if (isEsrLease(leaseNode)) {
                return buildEsrLease(leaseNode);
            }
        }
        return null;
    }

    private boolean isEsrLease(final JsonNode leaseNode) {
        return "esr".equals(leaseNode.path("source").asText(null));
    }

    private ESRetentionLease buildEsrLease(final JsonNode leaseNode) {
        return ESRetentionLease.builder()
                .leaseId(leaseNode.path("id").asText(null))
                .retainingSeqNo(leaseNode.path("retaining_seq_no").asLong())
                .timestamp(leaseNode.path("timestamp").asLong())
                .source(leaseNode.path("source").asText(null))
                .build();
    }
}
