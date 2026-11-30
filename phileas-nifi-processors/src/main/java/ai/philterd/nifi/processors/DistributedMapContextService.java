/*
 *     Copyright 2026 Philterd, LLC @ https://www.philterd.ai
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *          http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package ai.philterd.nifi.processors;

import ai.philterd.phileas.services.context.ContextService;
import org.apache.nifi.distributed.cache.client.Deserializer;
import org.apache.nifi.distributed.cache.client.DistributedMapCacheClient;
import org.apache.nifi.distributed.cache.client.Serializer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.HexFormat;
import java.util.function.Supplier;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * A Phileas {@link ContextService} for one redaction context, kept in a NiFi {@link DistributedMapCacheClient}.
 *
 * <p>Keys are HMAC-SHA256 values of the context and the original value under a secret key, so the cache holds no
 * original value, and a guessed value cannot be checked against the cache without the key. The replacements are
 * stored as values. A second key per replacement records that the replacement is in use, since the cache client
 * cannot search its values.</p>
 */
public class DistributedMapContextService implements ContextService {

    private static final Serializer<String> STRING_SERIALIZER =
            (value, out) -> out.write(value.getBytes(StandardCharsets.UTF_8));

    private static final Deserializer<String> STRING_DESERIALIZER =
            input -> input == null || input.length == 0 ? null : new String(input, StandardCharsets.UTF_8);

    private static final String HMAC = "HmacSHA256";

    private final DistributedMapCacheClient cache;
    private final String context;
    private final SecretKeySpec key;

    /**
     * @param cache The cache client.
     * @param context The redaction context.
     * @param key The secret the cache keys are derived with. Every processor and node sharing a cache must use the
     *            same key.
     */
    public DistributedMapContextService(final DistributedMapCacheClient cache, final String context, final byte[] key) {
        this.cache = cache;
        this.context = context;
        this.key = new SecretKeySpec(key, HMAC);
    }

    @Override
    public boolean containsToken(final String token) {
        try {
            return cache.containsKey(tokenKey(token), STRING_SERIALIZER);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public boolean containsReplacement(final String replacement) {
        try {
            return cache.containsKey(replacementKey(replacement), STRING_SERIALIZER);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public String getReplacement(final String token) {
        try {
            return cache.get(tokenKey(token), STRING_SERIALIZER, STRING_DESERIALIZER);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void putReplacement(final String token, final String replacement, final String filterType) {
        try {
            cache.put(tokenKey(token), replacement, STRING_SERIALIZER, STRING_SERIALIZER);
            cache.put(replacementKey(replacement), "", STRING_SERIALIZER, STRING_SERIALIZER);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public String computeReplacementIfAbsent(final String token, final String filterType,
                                             final Supplier<String> replacementSupplier) {
        try {
            final String key = tokenKey(token);
            final String existing = cache.get(key, STRING_SERIALIZER, STRING_DESERIALIZER);
            if (existing != null) {
                return existing;
            }
            final String generated = replacementSupplier.get();
            if (generated == null) {
                return null;
            }
            // Another thread or node may have stored a replacement since the get: keep whichever was stored first.
            final String previous = cache.getAndPutIfAbsent(key, generated, STRING_SERIALIZER, STRING_SERIALIZER,
                    STRING_DESERIALIZER);
            if (previous != null) {
                return previous;
            }
            cache.put(replacementKey(generated), "", STRING_SERIALIZER, STRING_SERIALIZER);
            return generated;
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    String tokenKey(final String token) {
        return "phileas:t:" + hmac(token);
    }

    String replacementKey(final String replacement) {
        return "phileas:r:" + hmac(replacement);
    }

    // The context is length-prefixed so that no context and value pair can produce the same input as another.
    private String hmac(final String value) {
        final byte[] contextBytes = context.getBytes(StandardCharsets.UTF_8);
        final byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
        final ByteBuffer input = ByteBuffer.allocate(Integer.BYTES + contextBytes.length + valueBytes.length)
                .putInt(contextBytes.length).put(contextBytes).put(valueBytes);
        try {
            // A Mac is not thread-safe, so each call gets its own.
            final Mac mac = Mac.getInstance(HMAC);
            mac.init(key);
            return HexFormat.of().formatHex(mac.doFinal(input.array()));
        } catch (final GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }

}
