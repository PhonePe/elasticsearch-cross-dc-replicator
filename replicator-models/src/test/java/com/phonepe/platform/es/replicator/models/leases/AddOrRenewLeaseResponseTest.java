package com.phonepe.platform.es.replicator.models.leases;

import org.elasticsearch.cluster.ClusterModule;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.xcontent.LoggingDeprecationHandler;
import org.elasticsearch.xcontent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;

class AddOrRenewLeaseResponseTest {

    @Test
    void testBuilderAndGetters() {
        AddOrRenewLeaseResponse response = AddOrRenewLeaseResponse.builder()
                .success(true)
                .result(AddOrRenewLeaseResponse.Result.ADDED)
                .errorMessage(null)
                .build();

        assertTrue(response.isSuccess());
        assertEquals(AddOrRenewLeaseResponse.Result.ADDED, response.getResult());
        assertNull(response.getErrorMessage());
    }

    @Test
    void testNoArgsConstructorDefaults() {
        AddOrRenewLeaseResponse response = new AddOrRenewLeaseResponse();
        assertFalse(response.isSuccess());
        assertNull(response.getResult());
        assertNull(response.getErrorMessage());
    }

    @Test
    void testRoundTripSuccess() throws IOException {
        AddOrRenewLeaseResponse original = AddOrRenewLeaseResponse.builder()
                .success(true)
                .result(AddOrRenewLeaseResponse.Result.ADDED)
                .errorMessage(null)
                .build();

        AddOrRenewLeaseResponse deserialized = roundTrip(original);

        assertEquals(original, deserialized);
        assertTrue(deserialized.isSuccess());
        assertEquals(AddOrRenewLeaseResponse.Result.ADDED, deserialized.getResult());
        assertNull(deserialized.getErrorMessage());
    }

    @Test
    void testRoundTripFailureWithErrorMessage() throws IOException {
        AddOrRenewLeaseResponse original = AddOrRenewLeaseResponse.builder()
                .success(false)
                .result(AddOrRenewLeaseResponse.Result.INVALID_RETAINING_SEQNO)
                .errorMessage("Sequence number is invalid")
                .build();

        AddOrRenewLeaseResponse deserialized = roundTrip(original);

        assertEquals(original, deserialized);
        assertFalse(deserialized.isSuccess());
        assertEquals(AddOrRenewLeaseResponse.Result.INVALID_RETAINING_SEQNO, deserialized.getResult());
        assertEquals("Sequence number is invalid", deserialized.getErrorMessage());
    }

    @ParameterizedTest
    @EnumSource(AddOrRenewLeaseResponse.Result.class)
    void testRoundTripForAllResultValues(AddOrRenewLeaseResponse.Result result) throws IOException {
        AddOrRenewLeaseResponse original = AddOrRenewLeaseResponse.builder()
                .success(true)
                .result(result)
                .errorMessage(null)
                .build();

        AddOrRenewLeaseResponse deserialized = roundTrip(original);

        assertEquals(result, deserialized.getResult());
    }

    @Test
    void testToXContentContainsExpectedFields() throws IOException {
        AddOrRenewLeaseResponse response = AddOrRenewLeaseResponse.builder()
                .success(true)
                .result(AddOrRenewLeaseResponse.Result.RENEWED)
                .errorMessage("some error")
                .build();

        XContentBuilder builder = XContentFactory.jsonBuilder();
        response.toXContent(builder, ToXContent.EMPTY_PARAMS);
        String json = Strings.toString(builder);

        assertTrue(json.contains("\"success\":true"), "JSON should contain success field");
        assertTrue(json.contains("\"result\":\"RENEWED\""), "JSON should contain result field");
        assertTrue(json.contains("\"errorMessage\":\"some error\""), "JSON should contain errorMessage field");
    }

    @Test
    void testResultEnumValueOfInvalidThrows() {
        assertThrows(IllegalArgumentException.class,
                () -> AddOrRenewLeaseResponse.Result.valueOf("NOT_A_RESULT"));
    }

    private XContentParser createParser(XContent xContent, BytesReference data) throws IOException {
        return xContent.createParser(xContentRegistry(), LoggingDeprecationHandler.INSTANCE, data.streamInput());
    }

    private NamedXContentRegistry xContentRegistry() {
        return new NamedXContentRegistry(ClusterModule.getNamedXWriteables());
    }

    private AddOrRenewLeaseResponse roundTrip(AddOrRenewLeaseResponse original) throws IOException {
        XContentBuilder builder = XContentFactory.jsonBuilder();
        original.toXContent(builder, ToXContent.EMPTY_PARAMS);
        BytesReference data = BytesReference.bytes(builder);

        XContentParser parser = createParser(XContentFactory.xContent(XContentType.JSON), data);
        return AddOrRenewLeaseResponse.fromXContent(parser);
    }
}

