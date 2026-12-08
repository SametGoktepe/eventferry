import type {
  OauthBearerToken,
  SaslOauthbearerConfig,
} from "@eventferry/kafka";

/**
 * AWS MSK IAM authentication for @eventferry/kafka.
 *
 * AWS MSK exposes IAM auth via SASL/OAUTHBEARER — the bearer token is an AWS
 * Signature V4 signature, not a JWT. This helper produces a token provider
 * compatible with eventferry's {@link SaslOauthbearerConfig.oauthBearerProvider}
 * shape, backed by the official `aws-msk-iam-sasl-signer-js` library.
 *
 * Wire it into the publisher's `sasl` option directly:
 *
 *   import { createMskIamSasl } from "@eventferry/kafka-iam";
 *
 *   new KafkaPublisher({
 *     brokers: ["b.cluster.us-east-1.amazonaws.com:9098"],
 *     ssl: true,
 *     sasl: createMskIamSasl({ region: "us-east-1" }),
 *   });
 */

/** Token returned by every `aws-msk-iam-sasl-signer-js` generator. */
export interface MskIamSignerResult {
  token: string;
  expiryTime: number;
}

/**
 * Minimal structural shape of the official AWS signer, kept here so the
 * helper compiles without `aws-msk-iam-sasl-signer-js` installed (it's an
 * optional peer). Each credential source is its own function in the signer:
 * `generateAuthToken` only ever uses the default credential chain.
 */
export interface MskIamSigner {
  /** Default AWS credential chain. */
  generateAuthToken(opts: {
    region: string;
    awsRoleSessionName?: string;
  }): Promise<MskIamSignerResult>;
  /** Named profile from the shared AWS config / credentials files. */
  generateAuthTokenFromProfile?(opts: {
    region: string;
    awsProfileName: string;
  }): Promise<MskIamSignerResult>;
  /** Assume an IAM role through STS, then sign. */
  generateAuthTokenFromRole?(opts: {
    region: string;
    awsRoleArn: string;
    awsRoleSessionName?: string;
  }): Promise<MskIamSignerResult>;
}

/** Options forwarded to `aws-msk-iam-sasl-signer-js`'s `generateAuthToken`. */
export interface MskIamSaslOptions {
  /** AWS region of the MSK cluster (e.g. "us-east-1"). REQUIRED. */
  region: string;
  /**
   * Optional named AWS profile to use (resolved by the signer the same way
   * the AWS SDK does). Mutually exclusive with `awsRoleArn`.
   */
  awsProfile?: string;
  /**
   * Optional IAM role to assume before signing. The signer calls
   * `AssumeRole` itself. Mutually exclusive with `awsProfile`.
   */
  awsRoleArn?: string;
  /** Session name to use with `awsRoleArn`. Default `"MSKSASLDefaultSession"`. */
  awsRoleSessionName?: string;
  /**
   * @deprecated Ignored: `aws-msk-iam-sasl-signer-js` has no such option.
   * With `awsRoleArn`, STS is called in `region`.
   */
  awsStsRegion?: string;
  /**
   * Optional pre-built signer (DI for tests). When set, the helper does NOT
   * dynamically import `aws-msk-iam-sasl-signer-js`.
   */
  signer?: MskIamSigner;
  /**
   * Optional override for the SASL principal. AWS MSK accepts any string;
   * default `"eventferry"` is the conventional name.
   */
  principal?: string;
  /**
   * Refresh-ahead window. Token is regenerated when its remaining lifetime
   * drops below this many milliseconds. Default 60_000 (60 s) — the
   * signer's default token lifetime is 15 minutes, so this leaves ~14 min
   * of usable cache between refreshes.
   */
  refreshAheadMs?: number;
}

/**
 * Construct the `sasl` block for `KafkaPublisher`. The returned config
 * memoizes the most recent token and refreshes it shortly before expiry —
 * librdkafka and kafkajs both invoke the provider on demand (no fixed
 * timer), so a process-local cache is the natural place for this.
 *
 * Concurrent invocations during a refresh dedupe onto a single in-flight
 * `generateAuthToken` call.
 */
export function createMskIamSasl(
  opts: MskIamSaslOptions,
): SaslOauthbearerConfig {
  if (!opts.region) {
    throw new Error("createMskIamSasl: `region` is required");
  }
  if (opts.awsProfile !== undefined && opts.awsRoleArn !== undefined) {
    throw new Error(
      "createMskIamSasl: `awsProfile` and `awsRoleArn` are mutually exclusive",
    );
  }
  const refreshAheadMs = opts.refreshAheadMs ?? 60_000;
  const principal = opts.principal ?? "eventferry";

  let cached: { token: string; expiryMs: number } | null = null;
  let inFlight: Promise<OauthBearerToken> | null = null;
  let signer: MskIamSigner | null = opts.signer ?? null;

  async function refresh(): Promise<OauthBearerToken> {
    if (!signer) signer = await importDefaultSigner();
    const result = await sign(signer, opts);
    // Some signers return expiry in seconds, some in ms. The official
    // aws-msk-iam-sasl-signer-js returns ms. Be defensive: anything below
    // year-2001 (in ms) is treated as seconds and rescaled.
    const expiryMs =
      result.expiryTime > 1_000_000_000_000
        ? result.expiryTime
        : result.expiryTime * 1000;
    cached = { token: result.token, expiryMs };
    return tokenFor(cached, principal);
  }

  return {
    mechanism: "oauthbearer",
    async oauthBearerProvider(): Promise<OauthBearerToken> {
      const now = Date.now();
      // Fast path: cached token still has plenty of headroom.
      if (cached && cached.expiryMs - now > refreshAheadMs) {
        return tokenFor(cached, principal);
      }
      // Dedup concurrent refresh attempts so a thundering herd hits the
      // signer once, not N times.
      if (!inFlight) {
        inFlight = refresh().finally(() => {
          inFlight = null;
        });
      }
      return inFlight;
    },
  };
}

/**
 * Pick the signer function for the configured credential source. Never fall
 * back to the default chain when a profile or role was asked for: that would
 * connect as the wrong IAM identity without any error.
 */
function sign(
  signer: MskIamSigner,
  opts: MskIamSaslOptions,
): Promise<MskIamSignerResult> {
  const { region, awsProfile, awsRoleArn, awsRoleSessionName } = opts;
  const session = awsRoleSessionName !== undefined ? { awsRoleSessionName } : {};
  if (awsProfile !== undefined) {
    if (!signer.generateAuthTokenFromProfile) {
      throw new Error(
        "createMskIamSasl: `awsProfile` needs a signer with generateAuthTokenFromProfile",
      );
    }
    return signer.generateAuthTokenFromProfile({ region, awsProfileName: awsProfile });
  }
  if (awsRoleArn !== undefined) {
    if (!signer.generateAuthTokenFromRole) {
      throw new Error(
        "createMskIamSasl: `awsRoleArn` needs a signer with generateAuthTokenFromRole",
      );
    }
    return signer.generateAuthTokenFromRole({ region, awsRoleArn, ...session });
  }
  return signer.generateAuthToken({ region, ...session });
}

function tokenFor(
  cached: { token: string; expiryMs: number },
  principal: string,
): OauthBearerToken {
  // Confluent driver requires {value, principal, lifetime}. kafkajs ignores
  // everything but `value` — supplying the extras is a no-op there.
  // librdkafka reads lifetime as the absolute expiry in epoch milliseconds.
  return {
    value: cached.token,
    principal,
    lifetime: cached.expiryMs,
  };
}

async function importDefaultSigner(): Promise<MskIamSigner> {
  try {
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    const mod: any = await import("aws-msk-iam-sasl-signer-js");
    // The package exports the generators directly OR on a default object
    // (CJS interop). Normalize both shapes into an MskIamSigner.
    const ns =
      typeof mod?.generateAuthToken === "function" ? mod : mod?.default;
    if (typeof ns?.generateAuthToken !== "function") {
      throw new Error("module shape mismatch — no generateAuthToken export found");
    }
    return {
      generateAuthToken: ns.generateAuthToken,
      generateAuthTokenFromProfile: ns.generateAuthTokenFromProfile,
      generateAuthTokenFromRole: ns.generateAuthTokenFromRole,
    };
  } catch (err) {
    throw new Error(
      'createMskIamSasl requires the "aws-msk-iam-sasl-signer-js" package. ' +
        'Run: npm i aws-msk-iam-sasl-signer-js. ' +
        `(underlying error: ${(err as Error).message})`,
    );
  }
}
