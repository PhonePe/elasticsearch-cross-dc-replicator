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

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.phonepe.platform.es.connector.sink.events.SinkEventsPublisher;
import com.phonepe.platform.es.connector.sink.exceptions.InvalidTokenException;
import com.phonepe.platform.es.connector.sink.exceptions.TokenEncryptionFailedException;
import com.phonepe.platform.es.connector.sink.utils.SinkUtils;
import lombok.extern.slf4j.Slf4j;

import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;

@Slf4j
@Singleton
public class TokenEncryptionManager {

    private static final String ALGORITHM = "AES/GCM/NoPadding";
    private static final int KEY_SIZE = 256;
    private static final int GCM_IV_LENGTH = 12;
    private static final int GCM_TAG_LENGTH = 128;
    private static final long MAX_TOKEN_AGE_MS = 30_000;
    private static final String TOKEN_AGE_FIELD = "timestamp";

    private final SecretKey secretKey;
    private final SecureRandom secureRandom;
    private final SinkEventsPublisher sinkEventsPublisher;
    private final ObjectMapper mapper;

    @Inject
    public TokenEncryptionManager(final SinkEventsPublisher sinkEventsPublisher,
                                  final ObjectMapper mapper) {
        this.secureRandom = new SecureRandom();
        this.secretKey = generateKey();
        this.sinkEventsPublisher = sinkEventsPublisher;
        this.mapper = mapper;
        log.info("TokenEncryptionManager initialized with AES-256-GCM encryption");
    }

    public String encrypt(final String documentId) {
        try {
            final long timestamp = System.currentTimeMillis();
            Map<String, Object> payload = new HashMap<>();
            payload.put(SinkUtils.LARGE_TRANSLOG_DOCUMENT_ID, documentId);
            payload.put(TOKEN_AGE_FIELD, timestamp);

            log.debug("Encrypting token for documentId: {} with timestamp: {}", documentId, timestamp);

            byte[] iv = new byte[GCM_IV_LENGTH];
            secureRandom.nextBytes(iv);

            Cipher cipher = Cipher.getInstance(ALGORITHM);
            GCMParameterSpec parameterSpec = new GCMParameterSpec(GCM_TAG_LENGTH, iv);
            cipher.init(Cipher.ENCRYPT_MODE, secretKey, parameterSpec);

            byte[] encryptedData = cipher.doFinal(mapper.writeValueAsBytes(payload));

            ByteBuffer byteBuffer = ByteBuffer.allocate(iv.length + encryptedData.length);
            byteBuffer.put(iv);
            byteBuffer.put(encryptedData);

            return Base64.getEncoder().encodeToString(byteBuffer.array());
        } catch (Exception e) {
            log.error("Failed to encrypt token", e);
            throw new TokenEncryptionFailedException("Failed to encrypt token", e);
        }
    }

    public void validateToken(final String encryptedToken, final String expectedDocumentId) {
        try {
            String documentId = decrypt(encryptedToken);
            if(documentId == null || documentId.isEmpty() || !documentId.equals(expectedDocumentId)) {
                log.error("Decrypted token does not contain a valid document ID");
                throw new InvalidTokenException("Decrypted token does not contain a valid document ID");
            }
        } catch (Exception e) {
            log.error("Token validation failed: {}", e.getMessage());
            sinkEventsPublisher.fireInvalidReplicationTokenDetectedEvent(expectedDocumentId, e.getMessage());
            throw e;
        }
    }

    private String decrypt(final String encryptedToken) {
        try {
            byte[] decoded = Base64.getDecoder().decode(encryptedToken);

            ByteBuffer byteBuffer = ByteBuffer.wrap(decoded);
            byte[] iv = new byte[GCM_IV_LENGTH];
            byteBuffer.get(iv);
            byte[] encryptedData = new byte[byteBuffer.remaining()];
            byteBuffer.get(encryptedData);

            Cipher cipher = Cipher.getInstance(ALGORITHM);
            GCMParameterSpec parameterSpec = new GCMParameterSpec(GCM_TAG_LENGTH, iv);
            cipher.init(Cipher.DECRYPT_MODE, secretKey, parameterSpec);

            byte[] decryptedData = cipher.doFinal(encryptedData);
            Map<String, Object> payloadMap = mapper.readValue(
                    decryptedData, new TypeReference<>() {}
            );

            if (!payloadMap.containsKey(SinkUtils.LARGE_TRANSLOG_DOCUMENT_ID) || !payloadMap.containsKey(TOKEN_AGE_FIELD)) {
                log.error("Invalid token format - missing required fields in map");
                throw new InvalidTokenException("Invalid token format - missing required fields in map");
            }

            String documentId = String.valueOf(payloadMap.get(SinkUtils.LARGE_TRANSLOG_DOCUMENT_ID));
            long tokenTimestamp = (Long) payloadMap.get(TOKEN_AGE_FIELD);

            long currentTime = System.currentTimeMillis();
            long tokenAge = currentTime - tokenTimestamp;

            if (tokenAge > MAX_TOKEN_AGE_MS) {
                final String errMsg = String.format("Token expired - age: %dms exceeds max allowed: %dms for documentId: %s", tokenAge, MAX_TOKEN_AGE_MS, documentId);
                log.error(errMsg);
                throw new InvalidTokenException(errMsg);
            } else if (tokenAge < 0) {
                final String errMsg = String.format("Token timestamp is in the future - clock skew detected for documentId: %s, skew: %dms", documentId, Math.abs(tokenAge));
                log.error(errMsg);
                throw new InvalidTokenException(errMsg);
            } else {
                log.info("Token validated successfully - documentId: {}, age: {}ms", documentId, tokenAge);
                return documentId;
            }
        } catch (Exception e) {
            log.error("Failed to decrypt token", e);
            throw new InvalidTokenException("Failed to decrypt token - invalid or tampered token", e);
        }
    }

    private SecretKey generateKey() {
        try {
            KeyGenerator keyGenerator = KeyGenerator.getInstance("AES");
            keyGenerator.init(KEY_SIZE, secureRandom);
            SecretKey key = keyGenerator.generateKey();
            log.info("Generated AES-256 encryption key successfully");
            return key;
        } catch (Exception e) {
            log.error("Failed to generate AES key", e);
            throw new IllegalStateException("Failed to generate AES encryption key", e);
        }
    }
}

