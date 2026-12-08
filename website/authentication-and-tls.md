---
title: "Kafka authentication and TLS (SASL, SCRAM, mTLS)"
description: "Configure Kafka authentication and TLS in eventferry: one-way TLS, mTLS, SASL PLAIN, SCRAM-SHA-256/512 and OAUTHBEARER on kafkajs and confluent."
---

# Kafka authentication and TLS (SASL, SCRAM, mTLS)

Every option for getting `KafkaPublisher` to authenticate against a real broker: TLS, SASL/PLAIN, SCRAM, OAUTHBEARER, mTLS, and dev clusters with self-signed certs.

eventferry treats **TLS verification as non-negotiable**. There is no `rejectUnauthorized: false` knob and there never will be — see [Dev cluster gotchas](#dev-cluster-with-a-self-signed-cert) for the right pattern.

---

## TLS

### One-way TLS (default trust store)

```ts
new KafkaPublisher({
  brokers: ["broker:9093"],
  ssl: true,
});
```

Uses the driver's default trust store (Node's system CAs on kafkajs, librdkafka's default on confluent). Works against any broker with a cert signed by a public CA.

### mTLS (mutual TLS)

Client certificate + key for broker-side auth:

```ts
import { readFileSync } from "node:fs";

new KafkaPublisher({
  brokers: ["broker:9093"],
  ssl: {
    ca: readFileSync("/etc/ssl/kafka-ca.pem"),
    cert: readFileSync("/etc/ssl/client.pem"),
    key: readFileSync("/etc/ssl/client-key.pem"),
    passphrase: "encrypted-key-password",   // optional
    servername: "broker.example.com",       // SNI override, optional
  },
});
```

| Field | What |
|---|---|
| `ca` | PEM-encoded CA bundle. String, Buffer, or array of either. |
| `cert` | Client cert PEM. Required for mTLS. |
| `key` | Client private key PEM. Required for mTLS. |
| `passphrase` | Password for an encrypted private key. |
| `servername` | SNI host override. Honored on kafkajs; documented no-op on confluent. |

---

## SASL — username + password

### PLAIN

Plain-text password, so use it over TLS. Used by managed Kafka services that hand out an API key and secret, and by self-managed clusters:

```ts
new KafkaPublisher({
  brokers,
  ssl: true,
  sasl: {
    mechanism: "plain",
    username: "<api-key>",
    password: "<api-secret>",
  },
});
```

### SCRAM-SHA-256 / SCRAM-SHA-512

Stronger hash, same surface:

```ts
new KafkaPublisher({
  brokers,
  ssl: true,
  sasl: {
    mechanism: "scram-sha-512",
    username,
    password,
  },
});
```

`plain`, `scram-sha-256` and `scram-sha-512` all use the same `{ mechanism, username, password }` shape and are supported on both drivers.

---

## SASL/OAUTHBEARER — OIDC providers and MSK IAM

The bring-your-own-token mechanism. The underlying client calls your provider when it needs a token:

```ts
new KafkaPublisher({
  brokers,
  ssl: true,
  sasl: {
    mechanism: "oauthbearer",
    oauthBearerProvider: async () => ({
      value: await getJwtToken(),
      principal: "service-name",      // REQUIRED on confluent, ignored on kafkajs
      lifetime: Date.now() + 3600_000, // REQUIRED on confluent: absolute expiry, epoch ms; ignored on kafkajs
      extensions: { scope: "kafka.write" }, // optional OIDC extensions
    }),
  },
});
```

### Driver asymmetry

| Field | kafkajs | confluent |
|---|---|---|
| `value` | required | required |
| `principal` | ignored | **required** (driver throws without it) |
| `lifetime` | ignored | **required**: absolute expiry in epoch milliseconds (for example `Date.now() + 15 * 60_000`), not a duration |
| `extensions` | ignored | optional |

For cross-driver portable code, **always populate all four**. Setting the extra fields on kafkajs is a no-op there.

### Cache inside your provider

The client calls `oauthBearerProvider` **on demand**, not on a fixed timer. If you don't cache, you will issue a new token on every call. Wrap the call:

```ts
let cached: { value: string; expiry: number } | null = null; // expiry: epoch ms

const toToken = (c: { value: string; expiry: number }) => ({
  value: c.value,
  principal: "service-name",
  lifetime: c.expiry,
});

const oauthBearerProvider = async () => {
  if (cached && cached.expiry - Date.now() > 60_000) return toToken(cached);
  const token = await issueFreshToken();
  cached = { value: token, expiry: parseExpiryFromJwt(token) };
  return toToken(cached);
};
```

For **AWS MSK IAM**, eventferry ships a turnkey version: see [AWS MSK IAM](/aws-msk-iam).

---

## SASL_SSL — combining the two

On the confluent driver, eventferry derives librdkafka's `security.protocol` from what you set (kafkajs takes `ssl` and `sasl` directly):

| Set | Computed `security.protocol` |
|---|---|
| no `ssl` + no `sasl` | `plaintext` |
| `ssl: true/{}` + no `sasl` | `ssl` |
| no `ssl` + `sasl` | `sasl_plaintext` |
| `ssl: true/{}` + `sasl` | `sasl_ssl` |

You don't set `security.protocol` yourself. If you do via `rawProducerConfig`, your value wins, but you shouldn't need it.

---

## Dev cluster with a self-signed cert

The right pattern is to **pin your CA**. Verification still happens — just against your CA instead of the system trust store.

```ts
new KafkaPublisher({
  brokers: ["dev-broker.internal:9093"],
  ssl: {
    ca: readFileSync("/path/to/dev-cluster-ca.pem"),
    servername: "kafka.dev.internal",     // when DNS doesn't match cert SAN
  },
});
```

**Never** add `rejectUnauthorized: false` (TypeScript rejects it anyway: it's not in the type). That disables verification entirely and opens every connection to a man-in-the-middle.

---

## IP-literal brokers (cert hostname mismatch)

When the broker address is an IP and the cert was issued for a hostname, set `servername`:

```ts
new KafkaPublisher({
  brokers: ["10.0.5.12:9093"],            // IP literal
  ssl: {
    ca: readFileSync("/etc/ssl/kafka-ca.pem"),
    servername: "broker.example.com",     // hostname the cert was issued for
  },
});
```

`servername` is honored by the **kafkajs** driver (Node's `tls.connect` reads it directly). It's a **documented no-op on the confluent driver**: librdkafka's kafkaJS-compat layer doesn't expose an SNI override, and SNI is derived from the broker address. Use the kafkajs driver when you need the SNI lever.

---

## SASL/GSSAPI (Kerberos)

Not currently supported: `SaslConfig` covers `plain`, `scram-sha-256`, `scram-sha-512` and `oauthbearer` only. If you need Kerberos, open an issue on the [GitHub repository](https://github.com/SametGoktepe/eventferry/issues) with your deployment shape.

---

## What's next

- **AWS-specific MSK IAM helper** → [AWS MSK IAM](/aws-msk-iam)
- **Producer tuning + driver choice** → [Kafka Publisher](/kafka-publisher)
- **Production deployment checklist** → [Operations Guide](/operations-guide)
