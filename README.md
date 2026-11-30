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
| Cache Key | A secret of at least 32 characters that the cache keys are derived from. Required with a Distributed Map Cache Client. Sensitive. |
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

A strategy with `"replacementScope": "CONTEXT"`, such as `RANDOM_REPLACE`, gives a value the same replacement in every flow file redacted in the same context. Each context keeps its own replacements, so the same value can get a different replacement in another context. Strategies with the default `DOCUMENT` scope do not use the cache.

Without a Distributed Map Cache Client, the replacements are kept in memory, separately in each processor on each node, until the processor stops. To share them across processors, nodes, and processor restarts, set Distributed Map Cache Client to a `DistributedMapCacheClient` controller service. With the services in NiFi 2:

1. Add a `MapCacheServer` controller service. Its Port defaults to `4557`. Raise its Maximum Cache Entries above the default of `10000`: the processor stores two entries per distinct value, and once the limit is reached the server evicts entries, after which an evicted value gets a new replacement. It keeps entries in memory unless its Persistence Directory is set, so set that directory to keep replacements across NiFi restarts. Enable it.
2. Add a `MapCacheClientService` with Server Hostname and Server Port pointing at that server, and enable it. In a cluster, point every node's client at the same server.
3. Select the client in the processor's Distributed Map Cache Client property.
4. Set Cache Key to a secret of at least 32 characters, such as the output of `openssl rand -base64 32`. NiFi encrypts sensitive properties in the flow definition and does not display them. To share one key across processors and nodes, put it in a sensitive parameter in a Parameter Context and reference it from each processor.

Other `DistributedMapCacheClient` services, such as `HazelcastMapCacheClient` and `RedisDistributedMapCacheClientService`, can be selected too, but only `MapCacheClientService` has been tested. A cache that expires or evicts entries breaks consistency for the values it drops: `HazelcastMapCacheClient` expires entries after 5 minutes unless its Hazelcast Entry Lifetime is set to `0 secs`, and a Redis server with a memory limit can evict keys.

What the cache holds, for each value in each context:

- A key `phileas:t:<hash>`, where the hash is the HMAC-SHA256 of the context and the original value under the Cache Key, mapped to the replacement.
- A key `phileas:r:<hash>`, the HMAC-SHA256 of the context and the replacement under the Cache Key, which records that the replacement is in use.

The original values are not stored, and without the Cache Key a guessed value cannot be checked against the cache. Anyone with both the cache and the key can check guesses, which is practical for values with few possibilities, such as an SSN or a phone number, so protect the key like the cache. Every processor and node that shares a cache must use the same key. Changing the key makes the existing entries unreachable, so values seen before get new replacements and consistency with earlier output is lost. The cache also links every flow file in a context that contained the same value. Secure the cache server and its persistence directory as you would the source data, and set an SSL Context Service on both `MapCacheServer` and `MapCacheClientService` so the cache traffic is encrypted.

## Relationships

| Relationship | Description |
|---|---|
| redacted | A new flow file with the redacted content and a `phileas.context` attribute. |
| original | The original flow file. |
| failure | A flow file that could not be redacted, with the reason in a `phileas.error` attribute. |

## License

Apache License 2.0. See [LICENSE](LICENSE).
