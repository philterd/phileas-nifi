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

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DistributedMapContextServiceTest {

    // Invented test keys, not used anywhere else.
    private static final byte[] KEY = "test-cache-key-0123456789abcdefghij".getBytes(StandardCharsets.UTF_8);
    private static final byte[] OTHER_KEY = "other-test-key-0123456789abcdefghij".getBytes(StandardCharsets.UTF_8);

    private static DistributedMapContextService service(final String context, final byte[] key) {
        return new DistributedMapContextService(new InMemoryMapCacheClient(), context, key);
    }

    @Test
    void theSameKeyGivesTheSameCacheKey() {
        assertEquals(service("a", KEY).tokenKey("123-45-6789"), service("a", KEY).tokenKey("123-45-6789"));
        assertEquals(service("a", KEY).replacementKey("{{{REDACTED-ssn}}}"),
                service("a", KEY).replacementKey("{{{REDACTED-ssn}}}"));
    }

    @Test
    void aDifferentKeyGivesADifferentCacheKey() {
        assertNotEquals(service("a", KEY).tokenKey("123-45-6789"), service("a", OTHER_KEY).tokenKey("123-45-6789"));
        assertNotEquals(service("a", KEY).replacementKey("x"), service("a", OTHER_KEY).replacementKey("x"));
    }

    @Test
    void contextsDoNotShareCacheKeys() {
        assertNotEquals(service("a", KEY).tokenKey("123-45-6789"), service("b", KEY).tokenKey("123-45-6789"));
        // A context ending where a value starts must not collide with the same characters split differently.
        assertNotEquals(service("ab", KEY).tokenKey("c"), service("a", KEY).tokenKey("bc"));
    }

    @Test
    void cacheKeysAreNotUnsaltedHashes() throws Exception {
        final String context = "a";
        final String value = "123-45-6789";
        final MessageDigest digest = MessageDigest.getInstance("SHA-256");
        final String unsalted = HexFormat.of().formatHex(
                digest.digest((context + '\u0000' + value).getBytes(StandardCharsets.UTF_8)));
        final String unsaltedPlain = HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));

        final String key = service(context, KEY).tokenKey(value);
        assertTrue(key.startsWith("phileas:t:"), key);
        assertNotEquals("phileas:t:" + unsalted, key);
        assertNotEquals("phileas:t:" + unsaltedPlain, key);
    }

}
