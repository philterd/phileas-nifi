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

import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class RedactWithPhileasTest {

    private static final String PATTERN_POLICY = """
            {"identifiers": {
              "emailAddress": {"emailAddressFilterStrategies": [{"strategy": "REDACT"}]},
              "ssn": {"ssnFilterStrategies": [{"strategy": "REDACT"}]}
            }}""";

    private static final String CONTEXT_SCOPE_POLICY = """
            {"identifiers": {
              "emailAddress": {"emailAddressFilterStrategies": [
                {"strategy": "RANDOM_REPLACE", "replacementScope": "CONTEXT"}]}
            }}""";

    private static final String PHEYE_POLICY = """
            {"identifiers": {
              "pheyes": [{"phEyeConfiguration": {"labels": ["person"]},
                          "phEyeFilterStrategies": [{"strategy": "REDACT"}]}]
            }}""";

    // An invented test key, not used anywhere else.
    private static final String CACHE_KEY = "test-cache-key-0123456789abcdefghij";

    private static TestRunner runner(final String policy) {
        final TestRunner runner = TestRunners.newTestRunner(RedactWithPhileas.class);
        runner.setProperty(RedactWithPhileas.POLICY, policy);
        return runner;
    }

    @Test
    void redactsWithAPatternPolicy() {

        final TestRunner runner = runner(PATTERN_POLICY);
        runner.enqueue("Contact jane@example.com about SSN 123-45-6789.");
        runner.run();

        runner.assertTransferCount(RedactWithPhileas.REL_REDACTED, 1);
        runner.assertTransferCount(RedactWithPhileas.REL_ORIGINAL, 1);
        runner.assertTransferCount(RedactWithPhileas.REL_FAILURE, 0);

        final MockFlowFile redacted = runner.getFlowFilesForRelationship(RedactWithPhileas.REL_REDACTED).get(0);
        redacted.assertContentEquals("Contact {{{REDACTED-email-address}}} about SSN {{{REDACTED-ssn}}}.");
        redacted.assertAttributeEquals(RedactWithPhileas.ATTRIBUTE_CONTEXT, "default");

        runner.getFlowFilesForRelationship(RedactWithPhileas.REL_ORIGINAL).get(0)
                .assertContentEquals("Contact jane@example.com about SSN 123-45-6789.");

    }

    @Test
    void readsThePolicyFromAFile(@TempDir final Path directory) throws Exception {

        final Path file = directory.resolve("policy.json");
        Files.writeString(file, PATTERN_POLICY);

        final TestRunner runner = TestRunners.newTestRunner(RedactWithPhileas.class);
        runner.setProperty(RedactWithPhileas.POLICY_FILE, file.toString());
        runner.enqueue("SSN 123-45-6789");
        runner.run();

        runner.getFlowFilesForRelationship(RedactWithPhileas.REL_REDACTED).get(0)
                .assertContentEquals("SSN {{{REDACTED-ssn}}}");

    }

    @Test
    void refusesAnInvalidPolicy() {
        runner("not a policy").assertNotValid();
        runner("{\"identifiers\": {\"ssn\": {\"ssnFilterStrategies\": \"REDACT\"}}}").assertNotValid();
        runner("{}").assertNotValid();
    }

    @Test
    void needsExactlyOnePolicy(@TempDir final Path directory) throws Exception {

        final TestRunner none = TestRunners.newTestRunner(RedactWithPhileas.class);
        none.assertNotValid();

        final Path file = directory.resolve("policy.json");
        Files.writeString(file, PATTERN_POLICY);
        final TestRunner both = runner(PATTERN_POLICY);
        both.setProperty(RedactWithPhileas.POLICY_FILE, file.toString());
        both.assertNotValid();

    }

    @Test
    void refusesAPhEyeFilterWithoutAModel() {
        runner(PHEYE_POLICY).assertNotValid();
    }

    @Test
    void keepsContextScopedReplacementsInMemory() {

        final TestRunner runner = runner(CONTEXT_SCOPE_POLICY);
        runner.enqueue("From jane@example.com");
        runner.enqueue("To jane@example.com");
        runner.enqueue("To jane@example.com", Map.of("tenant", "other"));
        runner.setProperty(RedactWithPhileas.CONTEXT, "${tenant:replaceNull('default')}");
        runner.run(3);

        final List<MockFlowFile> redacted = runner.getFlowFilesForRelationship(RedactWithPhileas.REL_REDACTED);
        final String first = replacement(redacted.get(0), "From ");
        assertFalse(first.contains("jane@example.com"));
        assertEquals(first, replacement(redacted.get(1), "To "));
        assertNotEquals(first, replacement(redacted.get(2), "To "));
        redacted.get(2).assertAttributeEquals(RedactWithPhileas.ATTRIBUTE_CONTEXT, "other");

    }

    @Test
    void keepsContextScopedReplacementsInTheCache() throws Exception {

        final InMemoryMapCacheClient cache = new InMemoryMapCacheClient();

        final TestRunner runner = runner(CONTEXT_SCOPE_POLICY);
        runner.addControllerService("cache", cache);
        runner.enableControllerService(cache);
        runner.setProperty(RedactWithPhileas.CACHE, "cache");
        runner.setProperty(RedactWithPhileas.CACHE_KEY, CACHE_KEY);
        runner.enqueue("From jane@example.com");
        runner.run();

        // A second processor, as on another node, with the same cache.
        final TestRunner other = runner(CONTEXT_SCOPE_POLICY);
        other.addControllerService("cache", cache);
        other.enableControllerService(cache);
        other.setProperty(RedactWithPhileas.CACHE, "cache");
        other.setProperty(RedactWithPhileas.CACHE_KEY, CACHE_KEY);
        other.enqueue("To jane@example.com");
        other.run();

        final String first = replacement(runner.getFlowFilesForRelationship(RedactWithPhileas.REL_REDACTED).get(0), "From ");
        assertEquals(first, replacement(other.getFlowFilesForRelationship(RedactWithPhileas.REL_REDACTED).get(0), "To "));

        // The original value is not in the cache, as a key or a value.
        for (final Map.Entry<String, byte[]> entry : cache.values.entrySet()) {
            assertFalse(entry.getKey().contains("jane"));
            assertFalse(new String(entry.getValue()).contains("jane"));
        }
        assertEquals(2, cache.values.size());

    }

    @Test
    void keepsContextsApartInTheCache() throws Exception {

        final InMemoryMapCacheClient cache = new InMemoryMapCacheClient();

        final TestRunner runner = runner(CONTEXT_SCOPE_POLICY);
        runner.addControllerService("cache", cache);
        runner.enableControllerService(cache);
        runner.setProperty(RedactWithPhileas.CACHE, "cache");
        runner.setProperty(RedactWithPhileas.CACHE_KEY, CACHE_KEY);
        runner.setProperty(RedactWithPhileas.CONTEXT, "${tenant}");
        runner.enqueue("To jane@example.com", Map.of("tenant", "a"));
        runner.enqueue("To jane@example.com", Map.of("tenant", "b"));
        runner.enqueue("To jane@example.com", Map.of("tenant", "a"));
        runner.run(3);

        final List<MockFlowFile> redacted = runner.getFlowFilesForRelationship(RedactWithPhileas.REL_REDACTED);
        final String a = replacement(redacted.get(0), "To ");
        assertNotEquals(a, replacement(redacted.get(1), "To "));
        assertEquals(a, replacement(redacted.get(2), "To "));

        // Each context stores its own token key and replacement key.
        assertEquals(4, cache.values.size());

    }

    @Test
    void requiresACacheKeyWithACache() throws Exception {

        final InMemoryMapCacheClient cache = new InMemoryMapCacheClient();
        final TestRunner runner = runner(PATTERN_POLICY);
        runner.addControllerService("cache", cache);
        runner.enableControllerService(cache);
        runner.setProperty(RedactWithPhileas.CACHE, "cache");
        runner.assertNotValid();

        runner.setProperty(RedactWithPhileas.CACHE_KEY, "x".repeat(RedactWithPhileas.MINIMUM_CACHE_KEY_LENGTH - 1));
        runner.assertNotValid();

        runner.setProperty(RedactWithPhileas.CACHE_KEY, "x".repeat(RedactWithPhileas.MINIMUM_CACHE_KEY_LENGTH));
        runner.assertValid();

    }

    @Test
    void doesNotNeedACacheKeyWithoutACache() {
        runner(PATTERN_POLICY).assertValid();
    }

    /** Runs only when PHEYE_TEST_MODEL_DIR names a PhEye model directory, such as ph-eye-pii-en-xsmall's onnx/. */
    @Test
    void redactsNamesWithAPhEyeModel() {

        final String model = System.getenv("PHEYE_TEST_MODEL_DIR");
        assumeTrue(model != null && !model.isBlank(), "PHEYE_TEST_MODEL_DIR is not set");

        final TestRunner runner = runner(PHEYE_POLICY);
        runner.setProperty(RedactWithPhileas.PHEYE_MODEL_DIRECTORY, model);
        runner.enqueue("George Washington was the first president of the United States.");
        runner.run();

        runner.assertTransferCount(RedactWithPhileas.REL_REDACTED, 1);
        final String text = runner.getFlowFilesForRelationship(RedactWithPhileas.REL_REDACTED).get(0).getContent();
        assertFalse(text.contains("George Washington"), text);
        assertTrue(text.contains("{{{REDACTED-"), text);

    }

    private static String replacement(final MockFlowFile flowFile, final String prefix) {
        final String content = flowFile.getContent();
        assertTrue(content.startsWith(prefix), content);
        return content.substring(prefix.length());
    }

}
