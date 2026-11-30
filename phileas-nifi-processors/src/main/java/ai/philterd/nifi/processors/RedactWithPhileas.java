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

import ai.philterd.phileas.PhileasConfiguration;
import ai.philterd.phileas.model.filtering.TextFilterResult;
import ai.philterd.phileas.policy.Identifiers;
import ai.philterd.phileas.policy.Policy;
import ai.philterd.phileas.policy.filters.PhEye;
import ai.philterd.phileas.policy.filters.pheye.PhEyeConfiguration;
import ai.philterd.phileas.services.context.ContextService;
import ai.philterd.phileas.services.context.DefaultContextService;
import ai.philterd.phileas.services.disambiguation.vector.InMemoryVectorService;
import ai.philterd.phileas.services.filters.filtering.PlainTextFilterService;
import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonParseException;
import com.google.gson.JsonParser;
import org.apache.nifi.annotation.behavior.InputRequirement;
import org.apache.nifi.annotation.behavior.WritesAttribute;
import org.apache.nifi.annotation.behavior.WritesAttributes;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnScheduled;
import org.apache.nifi.annotation.lifecycle.OnStopped;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.components.ValidationContext;
import org.apache.nifi.components.ValidationResult;
import org.apache.nifi.distributed.cache.client.DistributedMapCacheClient;
import org.apache.nifi.expression.ExpressionLanguageScope;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.util.StandardValidators;

import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Tags({"philter", "phileas", "pii", "phi", "redact", "redaction", "pseudonymization"})
@CapabilityDescription("Redacts PII and PHI in a flow file's text content with Phileas, running in-process. "
        + "Detection follows a Phileas redaction policy and is probabilistic: validate the output against your own data.")
@InputRequirement(InputRequirement.Requirement.INPUT_REQUIRED)
@WritesAttributes({
        @WritesAttribute(attribute = RedactWithPhileas.ATTRIBUTE_CONTEXT, description = "The context the content was redacted in."),
        @WritesAttribute(attribute = RedactWithPhileas.ATTRIBUTE_ERROR, description = "Why the flow file was routed to failure.")
})
public class RedactWithPhileas extends AbstractProcessor {

    public static final String ATTRIBUTE_CONTEXT = "phileas.context";
    public static final String ATTRIBUTE_ERROR = "phileas.error";

    public static final PropertyDescriptor POLICY = new PropertyDescriptor.Builder()
            .name("Policy")
            .description("The Phileas redaction policy, as JSON. Set this or Policy File, not both.")
            .required(false)
            .addValidator(StandardValidators.NON_BLANK_VALIDATOR)
            .build();

    public static final PropertyDescriptor POLICY_FILE = new PropertyDescriptor.Builder()
            .name("Policy File")
            .description("A file holding the Phileas redaction policy as JSON. Set this or Policy, not both. "
                    + "The file is read when the processor starts.")
            .required(false)
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .addValidator(StandardValidators.FILE_EXISTS_VALIDATOR)
            .build();

    public static final PropertyDescriptor PHEYE_MODEL_DIRECTORY = new PropertyDescriptor.Builder()
            .name("PhEye Model Directory")
            .description("A PhEye model directory, used by every PhEye filter in the policy that does not set its own "
                    + "modelPath. Every PhEye filter must have a model: the processor runs models in-process and "
                    + "does not call a PhEye service.")
            .required(false)
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .addValidator(StandardValidators.createDirectoryExistsValidator(true, false))
            .build();

    public static final PropertyDescriptor CONTEXT = new PropertyDescriptor.Builder()
            .name("Context")
            .description("The redaction context. Replacements from strategies with a CONTEXT replacement scope are "
                    + "consistent across all flow files redacted in the same context.")
            .required(true)
            .defaultValue("default")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.NON_BLANK_VALIDATOR)
            .build();

    public static final PropertyDescriptor CACHE = new PropertyDescriptor.Builder()
            .name("Distributed Map Cache Client")
            .description("Where CONTEXT-scoped replacements are kept, so they are consistent across processors, the "
                    + "nodes of a cluster, and restarts, for as long as the cache keeps its entries. Without it they "
                    + "are kept in memory in this processor until it stops.")
            .required(false)
            .identifiesControllerService(DistributedMapCacheClient.class)
            .build();

    /** The shortest Cache Key accepted, in characters. */
    static final int MINIMUM_CACHE_KEY_LENGTH = 32;

    public static final PropertyDescriptor CACHE_KEY = new PropertyDescriptor.Builder()
            .name("Cache Key")
            .description("A secret the cache keys are derived from, at least " + MINIMUM_CACHE_KEY_LENGTH
                    + " characters, such as the output of 'openssl rand -base64 32'. Required with a Distributed Map "
                    + "Cache Client. Use the same key on every processor and node that shares a cache. Changing it "
                    + "makes the cached replacements unreachable, so values seen before get new replacements.")
            .required(false)
            .sensitive(true)
            .addValidator(StandardValidators.NON_BLANK_VALIDATOR)
            .build();

    public static final PropertyDescriptor CHARACTER_SET = new PropertyDescriptor.Builder()
            .name("Character Set")
            .description("The character set of the flow file content, also used for the redacted content.")
            .required(true)
            .defaultValue(StandardCharsets.UTF_8.name())
            .addValidator(StandardValidators.CHARACTER_SET_VALIDATOR)
            .build();

    public static final Relationship REL_REDACTED = new Relationship.Builder()
            .name("redacted")
            .description("A new flow file with the redacted content.")
            .build();

    public static final Relationship REL_ORIGINAL = new Relationship.Builder()
            .name("original")
            .description("The original flow file, after it was redacted.")
            .build();

    public static final Relationship REL_FAILURE = new Relationship.Builder()
            .name("failure")
            .description("A flow file that could not be redacted, with the reason in the phileas.error attribute.")
            .build();

    private static final List<PropertyDescriptor> PROPERTIES =
            List.of(POLICY, POLICY_FILE, PHEYE_MODEL_DIRECTORY, CONTEXT, CACHE, CACHE_KEY, CHARACTER_SET);

    private static final Set<Relationship> RELATIONSHIPS = Set.of(REL_REDACTED, REL_ORIGINAL, REL_FAILURE);

    private volatile PlainTextFilterService.PreparedPolicy preparedPolicy;
    private volatile DistributedMapCacheClient cache;
    private volatile byte[] cacheKey;
    private final Map<String, ContextService> inMemoryContexts = new ConcurrentHashMap<>();

    @Override
    public Set<Relationship> getRelationships() {
        return RELATIONSHIPS;
    }

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return PROPERTIES;
    }

    @Override
    protected Collection<ValidationResult> customValidate(final ValidationContext context) {

        final List<ValidationResult> results = new ArrayList<>();

        if (context.getProperty(CACHE).isSet()) {
            final String key = context.getProperty(CACHE_KEY).getValue();
            if (key == null || key.isBlank()) {
                results.add(new ValidationResult.Builder().subject(CACHE_KEY.getName()).valid(false)
                        .explanation("a Cache Key is required with a Distributed Map Cache Client").build());
            } else if (key.length() < MINIMUM_CACHE_KEY_LENGTH) {
                results.add(new ValidationResult.Builder().subject(CACHE_KEY.getName()).valid(false)
                        .explanation("the Cache Key must be at least " + MINIMUM_CACHE_KEY_LENGTH + " characters").build());
            }
        }

        final boolean inline = context.getProperty(POLICY).isSet();
        final boolean file = context.getProperty(POLICY_FILE).isSet();

        if (inline == file) {
            results.add(new ValidationResult.Builder().subject("Policy").valid(false)
                    .explanation("set exactly one of Policy and Policy File").build());
            return results;
        }

        try {
            final String json = inline
                    ? context.getProperty(POLICY).getValue()
                    : Files.readString(Path.of(context.getProperty(POLICY_FILE).evaluateAttributeExpressions().getValue()));
            final String modelDirectory = context.getProperty(PHEYE_MODEL_DIRECTORY).evaluateAttributeExpressions().getValue();
            loadPolicy(json, modelDirectory);
        } catch (final IOException e) {
            results.add(new ValidationResult.Builder().subject("Policy File").valid(false)
                    .explanation("the policy file cannot be read: " + e.getMessage()).build());
        } catch (final IllegalArgumentException e) {
            results.add(new ValidationResult.Builder().subject(inline ? "Policy" : "Policy File").valid(false)
                    .explanation(e.getMessage()).build());
        }

        return results;

    }

    @OnScheduled
    public void onScheduled(final ProcessContext context) throws Exception {

        final String json = context.getProperty(POLICY).isSet()
                ? context.getProperty(POLICY).getValue()
                : Files.readString(Path.of(context.getProperty(POLICY_FILE).evaluateAttributeExpressions().getValue()));

        final Policy policy = loadPolicy(json, context.getProperty(PHEYE_MODEL_DIRECTORY).evaluateAttributeExpressions().getValue());

        // No HTTP client: every PhEye filter runs its model in-process (loadPolicy refuses any that would not).
        this.preparedPolicy = new PlainTextFilterService(new PhileasConfiguration(new Properties()), null).prepare(policy);
        this.cache = context.getProperty(CACHE).asControllerService(DistributedMapCacheClient.class);
        final String key = context.getProperty(CACHE_KEY).getValue();
        this.cacheKey = key == null ? null : key.getBytes(StandardCharsets.UTF_8);

    }

    @OnStopped
    public void onStopped() {
        preparedPolicy = null;
        cache = null;
        cacheKey = null;
        inMemoryContexts.clear();
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {

        final FlowFile original = session.get();

        if (original == null) {
            return;
        }

        try {

            final Charset charset = Charset.forName(context.getProperty(CHARACTER_SET).getValue());
            final String redactionContext = context.getProperty(CONTEXT).evaluateAttributeExpressions(original).getValue();

            final byte[] content = new byte[(int) original.getSize()];
            session.read(original, in -> in.readNBytes(content, 0, content.length));

            final TextFilterResult result = preparedPolicy.filter(contextService(redactionContext),
                    new InMemoryVectorService(), redactionContext, new String(content, charset));

            FlowFile redacted = session.create(original);
            redacted = session.write(redacted, out -> out.write(result.getFilteredText().getBytes(charset)));
            redacted = session.putAttribute(redacted, ATTRIBUTE_CONTEXT, redactionContext);

            session.transfer(redacted, REL_REDACTED);
            session.transfer(original, REL_ORIGINAL);

        } catch (final Exception e) {

            // The message names the failure, not the content: Phileas does not put input text in its exceptions.
            getLogger().error("Unable to redact {}", original, e);
            FlowFile failed = session.putAttribute(original, ATTRIBUTE_ERROR, String.valueOf(e.getMessage()));
            failed = session.penalize(failed);
            session.transfer(failed, REL_FAILURE);

        }

    }

    private ContextService contextService(final String redactionContext) {
        final DistributedMapCacheClient client = cache;
        if (client != null) {
            return new DistributedMapContextService(client, redactionContext, cacheKey);
        }
        return inMemoryContexts.computeIfAbsent(redactionContext, c -> new DefaultContextService());
    }

    /**
     * Parses a policy and gives each PhEye filter without a modelPath the model directory, if one is set.
     * @throws IllegalArgumentException if the policy is not a valid Phileas policy, or a PhEye filter has no model.
     */
    static Policy loadPolicy(final String json, final String modelDirectory) {

        final JsonElement element;
        try {
            element = JsonParser.parseString(json);
        } catch (final JsonParseException e) {
            throw new IllegalArgumentException("the policy is not valid JSON");
        }

        // Checked on the JSON: Policy creates an empty identifiers object when the policy has none.
        if (!element.isJsonObject() || !element.getAsJsonObject().has("identifiers")
                || !element.getAsJsonObject().get("identifiers").isJsonObject()) {
            throw new IllegalArgumentException("the policy must be a JSON object with an identifiers object");
        }

        final Policy policy;
        try {
            policy = new Gson().fromJson(element, Policy.class);
        } catch (final JsonParseException | IllegalStateException | NumberFormatException e) {
            throw new IllegalArgumentException("the policy is not a valid Phileas policy: " + e.getMessage());
        }

        if (policy.getIgnored() == null) {
            policy.setIgnored(new ArrayList<>());
        }

        final Identifiers identifiers = policy.getIdentifiers();
        final List<PhEye> phEyes = new ArrayList<>();
        if (identifiers.getPhEyes() != null) {
            phEyes.addAll(identifiers.getPhEyes());
        }
        if (identifiers.getPerson() != null) {
            phEyes.add(identifiers.getPerson());
        }

        for (final PhEye phEye : phEyes) {
            PhEyeConfiguration configuration = phEye.getPhEyeConfiguration();
            if (configuration == null) {
                configuration = new PhEyeConfiguration();
                phEye.setPhEyeConfiguration(configuration);
            }
            if (configuration.getModelPath() == null || configuration.getModelPath().isBlank()) {
                if (modelDirectory == null || modelDirectory.isBlank()) {
                    throw new IllegalArgumentException("a PhEye filter has no modelPath; set one in the policy "
                            + "or set PhEye Model Directory");
                }
                configuration.setModelPath(modelDirectory);
            }
        }

        return policy;

    }

}
