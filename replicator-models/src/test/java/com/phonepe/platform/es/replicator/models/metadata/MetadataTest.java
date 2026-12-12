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

package com.phonepe.platform.es.replicator.models.metadata;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import com.phonepe.platform.es.replicator.models.metadata.impl.IndexMetadata;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class MetadataTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void testIndexMetadataHasCorrectType() {
        IndexMetadata metadata = IndexMetadata.builder()
                .indexMetadata(sampleEsIndexMetadata())
                .build();

        assertEquals(MetadataType.INDEX, metadata.getType());
    }

    @Test
    void testIndexMetadataNoArgsConstructorHasCorrectType() {
        IndexMetadata metadata = new IndexMetadata();
        assertEquals(MetadataType.INDEX, metadata.getType());
    }

    @Test
    void testAcceptDispatchesToVisitIndexMetadata() {
        IndexMetadata metadata = IndexMetadata.builder()
                .indexMetadata(sampleEsIndexMetadata())
                .build();

        MetadataVisitor<String> visitor = indexMetadata -> "visited:" + indexMetadata.getEsIndexMetadata().getIndexName();

        String result = metadata.accept(visitor);
        assertEquals("visited:test-index", result);
    }

    @Test
    void testAcceptReturnsVisitorResult() {
        IndexMetadata metadata = IndexMetadata.builder()
                .indexMetadata(sampleEsIndexMetadata())
                .build();

        Integer result = metadata.accept(indexMetadata -> 42);
        assertEquals(42, result);
    }

    @Test
    void testAcceptWithNullReturningVisitor() {
        IndexMetadata metadata = IndexMetadata.builder()
                .indexMetadata(sampleEsIndexMetadata())
                .build();

        String result = metadata.accept(indexMetadata -> null);
        assertNull(result);
    }

    @Test
    void testJacksonSerialiseIndexMetadata() throws Exception {
        IndexMetadata original = IndexMetadata.builder()
                .indexMetadata(sampleEsIndexMetadata())
                .build();

        String json = MAPPER.writeValueAsString(original);

        assertTrue(json.contains("\"type\":\"INDEX\""),
                "Serialised JSON should contain type discriminator. JSON: " + json);
    }

    @Test
    void testJacksonIgnoresUnknownProperties() {
        String json = "{\"type\":\"INDEX\",\"unknown\":\"value\"," +
                "\"indexMetadata\":{\"indexName\":\"idx\",\"indexUUID\":\"uid\"," +
                "\"mappingVersion\":1,\"noOfReplicas\":1,\"noOfShards\":1,\"state\":\"open\"}}";

        assertDoesNotThrow(() -> MAPPER.readValue(json, Metadata.class));
    }

    @Test
    void testToStringContainsIndexName() {
        IndexMetadata metadata = IndexMetadata.builder()
                .indexMetadata(sampleEsIndexMetadata())
                .build();

        String str = metadata.toString();
        assertNotNull(str);
        assertTrue(str.contains("test-index"), "toString should contain the index name. Got: " + str);
    }

    private EsIndexMetadata sampleEsIndexMetadata() {
        return EsIndexMetadata.builder()
                .indexName("test-index")
                .indexUUID("test-uuid")
                .mappingVersion(1L)
                .noOfReplicas(1L)
                .noOfShards(3L)
                .state("open")
                .build();
    }
}

