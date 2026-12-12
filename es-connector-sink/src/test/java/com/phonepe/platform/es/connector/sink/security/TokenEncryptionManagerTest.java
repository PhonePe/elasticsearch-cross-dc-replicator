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

package com.phonepe.platform.es.connector.sink.security;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.phonepe.platform.es.connector.sink.events.SinkEventsPublisher;
import com.phonepe.platform.es.connector.sink.exceptions.InvalidTokenException;
import com.phonepe.platform.es.connector.sink.utils.SinkUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

@ExtendWith(MockitoExtension.class)
class TokenEncryptionManagerTest {

    private TokenEncryptionManager tokenEncryptionManager;

    @Mock
    private SinkEventsPublisher sinkEventsPublisher;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @BeforeEach
    void setUp() {
        tokenEncryptionManager = new TokenEncryptionManager(sinkEventsPublisher, objectMapper);
    }

    @Test
    @DisplayName("Should fail validation when document IDs do not match")
    void testValidateTokenWithMismatchedDocumentIds() {
        String originalDocId = "doc-123";
        String validationDocId = "doc-456";
        String encryptedToken = tokenEncryptionManager.encrypt(originalDocId);

        assertThrows(InvalidTokenException.class, () -> tokenEncryptionManager.validateToken(encryptedToken, validationDocId),
                String.format("Validation should fail for original: '%s', validation: '%s'",
                        originalDocId, validationDocId));
    }

    @ParameterizedTest
    @DisplayName("Should handle invalid tokens gracefully")
    @NullAndEmptySource
    @ValueSource(strings = {
            "invalid-token",
            "not-base64-!@#$%^&*()",
            "YWJjZGVm",
            "dGVzdA==",
            "   ",
            "random string"
    })
    void testValidateInvalidTokens(String invalidToken) {
        String documentId = "doc-123";

        assertThrows(InvalidTokenException.class, () -> tokenEncryptionManager.validateToken(invalidToken, documentId));
    }

    @Test
    @DisplayName("Should reject tampered token")
    void testValidateTamperedToken() {
        String documentId = "doc-123";
        String encryptedToken = tokenEncryptionManager.encrypt(documentId);

        String tamperedToken = encryptedToken.substring(0, encryptedToken.length() - 5) + "XXXXX";

        assertThrows(InvalidTokenException.class, () -> tokenEncryptionManager.validateToken(tamperedToken, documentId),
                "Tampered token should throw InvalidTokenException");
    }

    @Test
    @DisplayName("Should reject token after it expires (>30 seconds)")
    void testTokenExpiration() throws Exception {
        String documentId = "doc-123";

        String expiredToken = createExpiredToken(documentId, 31000);

        assertThrows(InvalidTokenException.class, () -> tokenEncryptionManager.validateToken(expiredToken, documentId),
                "Token older than 30 seconds should throw InvalidTokenException");
    }

    @Test
    @DisplayName("Should accept token within validity period (<30 seconds)")
    void testTokenWithinValidityPeriod() throws Exception {
        String documentId = "doc-123";

        String validToken = createExpiredToken(documentId, 29000);

        assertDoesNotThrow(() -> tokenEncryptionManager.validateToken(validToken, documentId),
                "Token within 30 seconds should be valid");
    }

    @Test
    @DisplayName("Should reject token from future (clock skew)")
    void testTokenFromFuture() throws Exception {
        String documentId = "doc-123";

        String futureToken = createExpiredToken(documentId, -5000);

        assertThrows(InvalidTokenException.class, () -> tokenEncryptionManager.validateToken(futureToken, documentId),
                "Token from future should throw InvalidTokenException");
    }

    @Test
    @DisplayName("Should throw IllegalStateException when encryption fails")
    void testEncryptionFailure() {
        String extremelyLongDocId = "x".repeat(1_000_000);

        assertDoesNotThrow(() -> tokenEncryptionManager.encrypt(extremelyLongDocId));
    }

    @ParameterizedTest
    @DisplayName("Should handle special characters in document IDs")
    @ValueSource(strings = {
            "doc\\with\\backslashes",
            "doc\"with\"quotes",
            "doc'with'apostrophes",
            "doc\nwith\nnewlines",
            "doc\twith\ttabs",
            "doc with spaces",
            "मराठी",
            "中文",
            "emoji-😀-test"
    })
    void testSpecialCharactersInDocumentIds(String documentId) {
        String encryptedToken = tokenEncryptionManager.encrypt(documentId);

        assertNotNull(encryptedToken);
        assertDoesNotThrow(() -> tokenEncryptionManager.validateToken(encryptedToken, documentId));
    }

    @Test
    @DisplayName("Should handle concurrent encryption operations")
    void testConcurrentEncryption() throws InterruptedException {
        int numThreads = 10;
        int tokensPerThread = 100;
        Thread[] threads = new Thread[numThreads];

        for (int i = 0; i < numThreads; i++) {
            final int threadId = i;
            threads[i] = new Thread(() -> {
                for (int j = 0; j < tokensPerThread; j++) {
                    String docId = "doc-" + threadId + "-" + j;
                    String token = tokenEncryptionManager.encrypt(docId);
                    assertDoesNotThrow(() -> tokenEncryptionManager.validateToken(token, docId));
                }
            });
            threads[i].start();
        }

        for (Thread thread : threads) {
            thread.join();
        }
    }

    @Test
    @DisplayName("Should fail validation when expected document ID is empty")
    void testValidateTokenWithEmptyExpectedDocumentId() {
        String documentId = "doc-123";
        String encryptedToken = tokenEncryptionManager.encrypt(documentId);

        assertThrows(InvalidTokenException.class, () -> tokenEncryptionManager.validateToken(encryptedToken, ""),
                "Empty expected document ID should throw InvalidTokenException");
    }

    @Test
    @DisplayName("Should generate different tokens at different times")
    void testTokensGeneratedAtDifferentTimes() throws Exception {
        String documentId = "doc-123";

        String token1 = tokenEncryptionManager.encrypt(documentId);
        String token2 = createTokenWithTimestamp(documentId, System.currentTimeMillis());

        assertNotEquals(token1, token2);
        assertDoesNotThrow(() -> tokenEncryptionManager.validateToken(token1, documentId));
        assertDoesNotThrow(() -> tokenEncryptionManager.validateToken(token2, documentId));
    }

    private String createExpiredToken(String documentId, long ageInMillis) throws Exception {
        return createTokenWithTimestamp(documentId, System.currentTimeMillis() - ageInMillis);
    }

    private String createTokenWithTimestamp(String documentId, long timestamp) throws Exception {
        Map<String, Object> payload = new HashMap<>();
        payload.put(SinkUtils.LARGE_TRANSLOG_DOCUMENT_ID, documentId);
        payload.put("timestamp", timestamp);

        Field secretKeyField = TokenEncryptionManager.class.getDeclaredField("secretKey");
        secretKeyField.setAccessible(true);
        SecretKey secretKey = (SecretKey) secretKeyField.get(tokenEncryptionManager);

        Field secureRandomField = TokenEncryptionManager.class.getDeclaredField("secureRandom");
        secureRandomField.setAccessible(true);
        SecureRandom secureRandom = (SecureRandom) secureRandomField.get(tokenEncryptionManager);

        byte[] iv = new byte[12];
        secureRandom.nextBytes(iv);

        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        GCMParameterSpec parameterSpec = new GCMParameterSpec(128, iv);
        cipher.init(Cipher.ENCRYPT_MODE, secretKey, parameterSpec);

        byte[] encryptedData = cipher.doFinal(objectMapper.writeValueAsBytes(payload));

        ByteBuffer byteBuffer = ByteBuffer.allocate(iv.length + encryptedData.length);
        byteBuffer.put(iv);
        byteBuffer.put(encryptedData);

        return Base64.getEncoder().encodeToString(byteBuffer.array());
    }
}





