package com.phonepe.platform.es.connector.source;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import java.util.List;
import org.junit.jupiter.api.Test;

class UtilsTest {

    @Test
    void testMatchesPattern_WhenPatternMatches() {
        List<String> patterns = List.of("index.*", "otherIndex");

        EsIndexMetadata mockMetadata = mock(EsIndexMetadata.class);
        when(mockMetadata.getIndexName()).thenReturn("index123");

        assertTrue(Utils.matchesPattern(mockMetadata, patterns));
    }

    @Test
    void testMatchesPattern_WhenNoPatternMatches() {
        List<String> patterns = List.of("index.*", "otherIndex");

        EsIndexMetadata mockMetadata = mock(EsIndexMetadata.class);
        when(mockMetadata.getIndexName()).thenReturn("noMatch");

        assertFalse(Utils.matchesPattern(mockMetadata, patterns));
    }

    @Test
    void testMatchesPattern_WithEmptyPatterns() {
        List<String> patterns = List.of();

        EsIndexMetadata mockMetadata = mock(EsIndexMetadata.class);
        when(mockMetadata.getIndexName()).thenReturn("noMatch");

        assertFalse(Utils.matchesPattern(mockMetadata, patterns));
    }

    @Test
    void testDoesNotMatchesPattern_WhenPatternMatches() {
        List<String> patterns = List.of("index.*", "otherIndex");

        EsIndexMetadata mockMetadata = mock(EsIndexMetadata.class);
        when(mockMetadata.getIndexName()).thenReturn("index123");

        assertFalse(Utils.doesNotMatchesPattern(mockMetadata, patterns));
    }

    @Test
    void testDoesNotMatchesPattern_WhenNoPatternMatches() {
        List<String> patterns = List.of("index.*", "otherIndex");

        EsIndexMetadata mockMetadata = mock(EsIndexMetadata.class);
        when(mockMetadata.getIndexName()).thenReturn("noMatch");

        assertTrue(Utils.doesNotMatchesPattern(mockMetadata, patterns));
    }

    @Test
    void testDoesNotMatchesPattern_WithEmptyPatterns() {
        List<String> patterns = List.of();

        EsIndexMetadata mockMetadata = mock(EsIndexMetadata.class);
        when(mockMetadata.getIndexName()).thenReturn("index123");

        assertTrue(Utils.doesNotMatchesPattern(mockMetadata, patterns));
    }

}
