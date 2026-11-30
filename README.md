# Phileas NiFi processor

An Apache NiFi 2 processor, `RedactWithPhileas`, that redacts PII and PHI in a flow file's text content. It runs [Phileas](https://github.com/philterd/phileas) inside NiFi, with no Philter server and no outside service, and follows a Phileas redaction policy. PhEye models run in-process through ONNX Runtime.

Detection is probabilistic and configurable. The processor helps reduce the sensitive data that passes through a flow, and it does not find every instance. Validate the output against your own data before relying on it.

## Requirements

- Apache NiFi 2.x. The processor is built against NiFi 2.13.0.
- Java 21 for policies without PhEye filters. Java 25 for PhEye filters, because `phileas-pheye-onnx` 1.1.0 is compiled for Java 25. On Java 21, a policy with a PhEye filter fails when the processor starts with `UnsupportedClassVersionError`. The `apache/nifi` images run Java 21, so a PhEye policy needs NiFi started with a Java 25 `JAVA_HOME`.

## Build

```bash
./mvnw clean verify
```

The NAR is written to `phileas-nifi-nar/target/phileas-nifi-nar-<version>.nar`.

To also run the test that uses a PhEye model, set `PHEYE_TEST_MODEL_DIR` to a model directory, such as the one for [ph-eye-pii-en-xsmall](https://huggingface.co/philterd/ph-eye-pii-en-xsmall). The test is skipped otherwise.

## Install

Copy the NAR into NiFi's `nar_extensions` directory. NiFi loads it without a restart. Alternatively, copy it into `lib` and restart NiFi.

## Configure

| Property | Description |
|---|---|
| Policy | The Phileas redaction policy, as JSON. Set this or Policy File. |
| Policy File | A file holding the policy as JSON, read when the processor starts. Set this or Policy. |
| PhEye Model Directory | A PhEye model directory, used by every PhEye filter that does not set its own `modelPath`. |
| Context | The redaction context, `default` unless set. Supports Expression Language with flow file attributes. |
| Distributed Map Cache Client | Optional. Where `CONTEXT`-scoped replacements are kept. |
| Character Set | The character set of the content, `UTF-8` unless set. |

The policy format is described in the [Phileas documentation](https://philterd.github.io/phileas/). For example, this policy redacts email addresses and SSNs:

```json
{
  "identifiers": {
    "emailAddress": {"emailAddressFilterStrategies": [{"strategy": "REDACT"}]},
    "ssn": {"ssnFilterStrategies": [{"strategy": "REDACT"}]}
  }
}
```

With it, `Contact jane@example.com about SSN 123-45-6789.` becomes `Contact {{{REDACTED-email-address}}} about SSN {{{REDACTED-ssn}}}.`

Every PhEye filter must have a model, either its own `modelPath` or the PhEye Model Directory property. The processor does not call a PhEye service.

### Consistent pseudonymization

A strategy with `"replacementScope": "CONTEXT"`, such as `RANDOM_REPLACE`, gives a value the same replacement in every flow file redacted in the same context. Without a Distributed Map Cache Client the replacements are kept in memory on each node until the processor stops. With one, they are shared across nodes and restarts. The cache keys are SHA-256 hashes of the context and the original value. The replacements are stored as values.

## Relationships

| Relationship | Description |
|---|---|
| redacted | A new flow file with the redacted content and a `phileas.context` attribute. |
| original | The original flow file. |
| failure | A flow file that could not be redacted, with the reason in a `phileas.error` attribute. |

## License

Apache License 2.0. See [LICENSE](LICENSE).
