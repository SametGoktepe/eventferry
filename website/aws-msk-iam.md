---
title: "AWS MSK IAM authentication in Node.js"
description: "AWS MSK IAM authentication in Node.js with @eventferry/kafka-iam: createMskIamSasl, token caching, named profiles, assumed roles and IAM permissions."
---

# AWS MSK IAM authentication in Node.js

AWS MSK exposes IAM auth via SASL/OAUTHBEARER — the bearer token is an AWS Signature V4 signature, not a JWT. `@eventferry/kafka-iam` wraps the official `aws-msk-iam-sasl-signer-js` library and gives you a one-liner `sasl` block for the publisher.

It is a separate package on purpose: the core `@eventferry/kafka` stays AWS-free, so users who don't run MSK never pull the AWS signer into their tree.

---

## Install

```bash
npm i @eventferry/kafka-iam aws-msk-iam-sasl-signer-js
```

`aws-msk-iam-sasl-signer-js` is the AWS-official SigV4 signer; declared as an optional peer.

---

## Minimal usage

```ts
import { KafkaPublisher } from "@eventferry/kafka";
import { createMskIamSasl } from "@eventferry/kafka-iam";

const publisher = new KafkaPublisher({
  brokers: ["b-1.cluster.us-east-1.amazonaws.com:9098"],
  ssl: true,
  sasl: createMskIamSasl({ region: "us-east-1" }),
});

await publisher.connect();
```

`createMskIamSasl({ region })` returns a `SaslOauthbearerConfig` — drops directly into `KafkaPublisher`'s `sasl` option. `region` is required; the helper throws without it.

Without `awsProfile` or `awsRoleArn`, the signer uses the default AWS credential chain, so there is no explicit credential plumbing. It works with both the kafkajs and confluent drivers; the helper supplies the `principal` and `lifetime` fields the confluent driver requires.

---

## Named profile

```ts
createMskIamSasl({
  region: "us-east-1",
  awsProfile: "prod",                     // named profile from the shared AWS config / credentials files
});
```

Use when the environment has multiple profiles or you're running locally against a non-default one. The profile is resolved by the signer (`generateAuthTokenFromProfile`) and is never silently replaced by the default chain.

---

## Assumed role

```ts
createMskIamSasl({
  region: "us-east-1",
  awsRoleArn: "arn:aws:iam::123456789012:role/eventferry-publisher",
  awsRoleSessionName: "eventferry-prod",  // default "MSKSASLDefaultSession"
});
```

The signer assumes the role through STS (in `region`) before signing. Useful for cross-account MSK clusters where your service runs under a different account than the broker.

`awsProfile` and `awsRoleArn` are **mutually exclusive** — pick one.

---

## Token caching

MSK IAM tokens have a **15-minute lifetime**. The helper caches the most recent token process-locally and refreshes shortly before expiry:

- Default `refreshAheadMs: 60_000` — the cache returns a fresh token when remaining lifetime drops below 60 seconds.
- Concurrent invocations during a refresh **share a single in-flight signer call** — no thundering herd at the SigV4 signer.
- Transient signer failures **clear the in-flight slot** so the next call retries cleanly.

Tighten or loosen the refresh window:

```ts
createMskIamSasl({
  region: "us-east-1",
  refreshAheadMs: 120_000,                // refresh 2 min before expiry
});
```


---

## Custom principal name

The SASL principal handed to the client defaults to `"eventferry"`. Override it with `principal`:

```ts
createMskIamSasl({
  region: "us-east-1",
  principal: "orders-service",
});
```

This is only the client-side principal name. The IAM identity is still determined by the SigV4 signature.

---

## Testing — custom signer DI

For tests or non-standard signers:

```ts
createMskIamSasl({
  region: "us-east-1",
  signer: {
    async generateAuthToken({ region }) {
      return {
        token: await mySignerFor(region),
        expiryTime: Date.now() + 15 * 60 * 1000,
      };
    },
  },
});
```

When `signer` is set, the helper does NOT dynamically import `aws-msk-iam-sasl-signer-js`, which is useful for unit tests without AWS credentials. A custom signer used with `awsProfile` or `awsRoleArn` must also implement `generateAuthTokenFromProfile` or `generateAuthTokenFromRole`.

---

## IAM permissions

The IAM identity running the publisher needs at least `kafka-cluster:Connect` on the cluster and `kafka-cluster:WriteData` and `kafka-cluster:DescribeTopic` on the topics it writes to. Because the producer is idempotent by default, it also needs `kafka-cluster:WriteDataIdempotently` on the cluster. The admin helpers (`publisher.admin()`, `ensureTopics`, `healthCheck`, `validateTopicsOnConnect`) need further topic and cluster actions, and transactional producers need transactional-id permissions.

The exact action and resource ARNs depend on your cluster, so build the policy from the [AWS MSK IAM access control documentation](https://docs.aws.amazon.com/msk/latest/developerguide/iam-access-control.html) rather than copying a template.

---

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| `createMskIamSasl requires the "aws-msk-iam-sasl-signer-js" package` | Optional peer not installed — `npm i aws-msk-iam-sasl-signer-js`. |
| `Could not load credentials from any providers` | The AWS credential chain didn't find anything. Set `AWS_PROFILE`, or attach an IAM role to the host. |
| Producer fails to authenticate right after connecting | Token signed for the wrong region, the IAM identity lacks `kafka-cluster:Connect`, or IAM auth is not enabled on the cluster. |
| Works locally, fails in EKS | Service account → IAM role mapping (IRSA) missing. Annotate the SA with `eks.amazonaws.com/role-arn`. |

---

## What's next

- **General OAUTHBEARER + other SASL mechanisms** → [Authentication and TLS](/authentication-and-tls)
- **Producer config** → [Kafka Publisher](/kafka-publisher)
- **Multi-instance EOS on MSK** → [Transactions and EOS](/transactions-and-eos)
