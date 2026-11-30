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
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.function.Supplier;

/**
 * A Phileas {@link ContextService} for one redaction context, kept in a NiFi {@link DistributedMapCacheClient}.
 *
 * <p>Keys are SHA-256 hashes of the context and the original value, so the cache holds no original value as a key.
 * The replacements are stored as values. A second key per replacement records that the replacement is in use, since
 * the cache client cannot search its values.</p>
 */
public class DistributedMapContextService implements ContextService {

    private static final Serializer<String> STRING_SERIALIZER =
            (value, out) -> out.write(value.getBytes(StandardCharsets.UTF_8));

    private static final Deserializer<String> STRING_DESERIALIZER =
            input -> input == null || input.length == 0 ? null : new String(input, StandardCharsets.UTF_8);

    private final DistributedMapCacheClient cache;
    private final String context;

    public DistributedMapContextService(final DistributedMapCacheClient cache, final String context) {
        this.cache = cache;
        this.context = context;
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

    private String tokenKey(final String token) {
        return "phileas:t:" + sha256(token);
    }

    private String replacementKey(final String replacement) {
        return "phileas:r:" + sha256(replacement);
    }

    private String sha256(final String value) {
        try {
            final MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest((context + '\u0000' + value).getBytes(StandardCharsets.UTF_8)));
        } catch (final NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

}
