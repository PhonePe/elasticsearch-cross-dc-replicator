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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.phonepe.platform.es.replicator.models.leases.ESRetentionLease;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Optional;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class ShardRetentionLeaseResponseParserTest {

    private ShardRetentionLeaseResponseParser parser;

    @BeforeEach
    void setUp() {
        parser = new ShardRetentionLeaseResponseParser(new ObjectMapper());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("provideEmptyResultScenarios")
    void testParseResponseReturnsEmpty(final String testName, final String json) throws IOException {
        // Act
        final Optional<ESRetentionLease> result = parseJSON(json);

        // Assert
        assertFalse(result.isPresent(), "Expected empty result for: " + testName);
    }

    private static Stream<Arguments> provideEmptyResultScenarios() {
        return Stream.of(
                Arguments.of(
                        "No ESR lease (peer_recovery source)",
                        buildValidESRLeaseJSON("test-index", "0", true, 150, "peer/xyz", "peer_recovery", 140, 1700000006000L)
                ),
                Arguments.of(
                        "Empty leases array",
                        "{\"indices\":{\"test-index\":{\"shards\":{\"0\":[" +
                                "{\"routing\":{\"primary\":true},\"seq_no\":{\"local_checkpoint\":50}," +
                                "\"retention_leases\":{\"leases\":[]}}]}}}}"
                ),
                Arguments.of(
                        "Missing local checkpoint",
                        "{\"indices\":{\"test-index\":{\"shards\":{\"0\":[" +
                                "{\"routing\":{\"primary\":true}," +
                                "\"retention_leases\":{\"leases\":[{\"id\":\"esr-lease\",\"source\":\"esr\",\"retaining_seq_no\":100,\"timestamp\":1700000007000}]}}]}}}}"
                ),
                Arguments.of(
                        "Missing retention leases",
                        "{\"indices\":{\"test-index\":{\"shards\":{\"0\":[" +
                                "{\"routing\":{\"primary\":true},\"seq_no\":{\"local_checkpoint\":75}}]}}}}"
                ),
                Arguments.of(
                        "No primary shard",
                        buildValidESRLeaseJSON("test-index", "0", false, 80, "esr-lease", "esr", 75, 1700000008000L)
                ),
                Arguments.of(
                        "Missing indices node",
                        "{}"
                ),
                Arguments.of(
                        "Missing shards node",
                        "{\"indices\":{\"test-index\":{}}}"
                ),
                Arguments.of(
                        "Empty shard array",
                        "{\"indices\":{\"test-index\":{\"shards\":{\"0\":[]}}}}"
                ),
                Arguments.of(
                        "Local checkpoint as string",
                        "{\"indices\":{\"test-index\":{\"shards\":{\"0\":[" +
                                "{\"routing\":{\"primary\":true},\"seq_no\":{\"local_checkpoint\":\"not-a-number\"}," +
                                "\"retention_leases\":{\"leases\":[{\"id\":\"esr-lease\",\"source\":\"esr\",\"retaining_seq_no\":100,\"timestamp\":1700000012000}]}}]}}}}"
                )
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("provideValidESRLeaseScenarios")
    void testParseValidESRLease(final String testName, final String json,
                                final String expectedLeaseId, final String expectedSource,
                                final long expectedRetainingSeqNo, final long expectedTimestamp,
                                final long expectedLocalCheckpoint) throws IOException {
        // Act
        final Optional<ESRetentionLease> result = parseJSON(json);

        // Assert
        assertTrue(result.isPresent(), "Expected lease to be present for: " + testName);
        final ESRetentionLease lease = result.get();
        assertEquals(expectedLeaseId, lease.getLeaseId(), "Lease ID mismatch");
        assertEquals(expectedSource, lease.getSource(), "Source mismatch");
        assertEquals(expectedRetainingSeqNo, lease.getRetainingSeqNo(), "Retaining seq no mismatch");
        assertEquals(expectedTimestamp, lease.getTimestamp(), "Timestamp mismatch");
        assertEquals(expectedLocalCheckpoint, lease.getLocalCheckpoint(), "Local checkpoint mismatch");
    }

    private static Stream<Arguments> provideValidESRLeaseScenarios() {
        return Stream.of(
                Arguments.of(
                        "Valid ESR lease",
                        buildValidESRLeaseJSON("test-index", "0", true, 12345, "esr-test-lease", "esr", 12340, 1700000000000L),
                        "esr-test-lease", "esr", 12340L, 1700000000000L, 12345L
                ),
                Arguments.of(
                        "Negative local checkpoint",
                        buildValidESRLeaseJSON("test-index", "0", true, -1, "esr-lease", "esr", 0, 1700000013000L),
                        "esr-lease", "esr", 0L, 1700000013000L, -1L
                ),
                Arguments.of(
                        "Zero values",
                        buildValidESRLeaseJSON("test-index", "0", true, 0, "esr-lease", "esr", 0, 0),
                        "esr-lease", "esr", 0L, 0L, 0L
                ),
                Arguments.of(
                        "Large numbers",
                        buildValidESRLeaseJSON("test-index", "0", true, Long.MAX_VALUE, "esr-lease", "esr", Long.MAX_VALUE - 1, Long.MAX_VALUE - 2),
                        "esr-lease", "esr", Long.MAX_VALUE - 1, Long.MAX_VALUE - 2, Long.MAX_VALUE
                ),
                Arguments.of(
                        "Special characters in lease ID",
                        buildValidESRLeaseJSON("test-index", "0", true, 100, "esr:test-index[0]@node-123", "esr", 95, 1700000014000L),
                        "esr:test-index[0]@node-123", "esr", 95L, 1700000014000L, 100L
                )
        );
    }

    @Test
    void testParseResponseWithPrimaryAndReplicaShards() throws IOException {
        // Arrange
        final String json = "{\"indices\":{\"test-index\":{\"shards\":{\"0\":[" +
                "{\"routing\":{\"primary\":true},\"seq_no\":{\"local_checkpoint\":100}," +
                "\"retention_leases\":{\"leases\":[{\"id\":\"esr-primary\",\"source\":\"esr\",\"retaining_seq_no\":95,\"timestamp\":1700000001000}]}}," +
                "{\"routing\":{\"primary\":false},\"seq_no\":{\"local_checkpoint\":99}," +
                "\"retention_leases\":{\"leases\":[{\"id\":\"peer/xyz\",\"source\":\"peer_recovery\",\"retaining_seq_no\":90,\"timestamp\":1700000002000}]}}" +
                "]}}}}";

        // Act
        final Optional<ESRetentionLease> result = parseJSON(json);

        // Assert
        assertTrue(result.isPresent());
        assertEquals("esr-primary", result.get().getLeaseId());
        assertEquals(100L, result.get().getLocalCheckpoint());
    }

    @Test
    void testParseResponseWithMultipleLeasesReturnsESRLease() throws IOException {
        // Arrange
        final String json = "{\"indices\":{\"test-index\":{\"shards\":{\"0\":[" +
                "{\"routing\":{\"primary\":true},\"seq_no\":{\"local_checkpoint\":200}," +
                "\"retention_leases\":{\"leases\":[" +
                "{\"id\":\"peer/abc\",\"source\":\"peer_recovery\",\"retaining_seq_no\":180,\"timestamp\":1700000003000}," +
                "{\"id\":\"esr-123\",\"source\":\"esr\",\"retaining_seq_no\":190,\"timestamp\":1700000004000}," +
                "{\"id\":\"other\",\"source\":\"other\",\"retaining_seq_no\":185,\"timestamp\":1700000005000}" +
                "]}}]}}}}";

        // Act
        final Optional<ESRetentionLease> result = parseJSON(json);

        // Assert
        assertTrue(result.isPresent());
        assertEquals("esr-123", result.get().getLeaseId());
        assertEquals(190L, result.get().getRetainingSeqNo());
    }

    @Test
    void testParseResponseWithMultipleIndices() throws IOException {
        // Arrange
        final String json = "{\"indices\":{" +
                "\"index-1\":{\"shards\":{\"0\":[{\"routing\":{\"primary\":true},\"seq_no\":{\"local_checkpoint\":50}," +
                "\"retention_leases\":{\"leases\":[{\"id\":\"peer/abc\",\"source\":\"peer_recovery\",\"retaining_seq_no\":45,\"timestamp\":1700000009000}]}}]}}," +
                "\"index-2\":{\"shards\":{\"0\":[{\"routing\":{\"primary\":true},\"seq_no\":{\"local_checkpoint\":300}," +
                "\"retention_leases\":{\"leases\":[{\"id\":\"esr-index2\",\"source\":\"esr\",\"retaining_seq_no\":295,\"timestamp\":1700000010000}]}}]}}" +
                "}}";

        // Act
        final Optional<ESRetentionLease> result = parseJSON(json);

        // Assert
        assertTrue(result.isPresent());
        assertEquals("esr-index2", result.get().getLeaseId());
        assertEquals(300L, result.get().getLocalCheckpoint());
    }

    @Test
    void testParseResponseWithMultipleShards() throws IOException {
        // Arrange
        final String json = "{\"indices\":{\"test-index\":{\"shards\":{" +
                "\"0\":[{\"routing\":{\"primary\":false},\"seq_no\":{\"local_checkpoint\":10},\"retention_leases\":{\"leases\":[]}}]," +
                "\"1\":[{\"routing\":{\"primary\":true},\"seq_no\":{\"local_checkpoint\":500}," +
                "\"retention_leases\":{\"leases\":[{\"id\":\"esr-shard1\",\"source\":\"esr\",\"retaining_seq_no\":495,\"timestamp\":1700000011000}]}}]" +
                "}}}}";

        // Act
        final Optional<ESRetentionLease> result = parseJSON(json);

        // Assert
        assertTrue(result.isPresent());
        assertEquals("esr-shard1", result.get().getLeaseId());
        assertEquals(500L, result.get().getLocalCheckpoint());
    }


    @Test
    void testParseResponseWithInvalidJSON() {
        // Arrange
        final String json = "{ invalid json }";

        // Act & Assert
        assertThrows(IOException.class, () -> parseJSON(json));
    }

    @Test
    void testParseResponseWithNullInputStream() {
        // Act & Assert
        assertThrows(IllegalArgumentException.class, () ->
                parser.parseRetentionLeaseWithCheckpoint(null)
        );
    }

    private Optional<ESRetentionLease> parseJSON(final String json) throws IOException {
        return parser.parseRetentionLeaseWithCheckpoint(toInputStream(json));
    }

    private InputStream toInputStream(final String content) {
        return new ByteArrayInputStream(content.getBytes());
    }

    private static String buildValidESRLeaseJSON(final String indexName, final String shardId, final boolean isPrimary,
                                          final long localCheckpoint, final String leaseId, final String source,
                                          final long retainingSeqNo, final long timestamp) {
        return String.format(
                "{\"indices\":{\"%s\":{\"shards\":{\"%s\":[" +
                        "{\"routing\":{\"primary\":%s},\"seq_no\":{\"local_checkpoint\":%d}," +
                        "\"retention_leases\":{\"leases\":[{\"id\":\"%s\",\"source\":\"%s\",\"retaining_seq_no\":%d,\"timestamp\":%d}]}}]}}}}",
                indexName, shardId, isPrimary, localCheckpoint, leaseId, source, retainingSeqNo, timestamp
        );
    }
}

