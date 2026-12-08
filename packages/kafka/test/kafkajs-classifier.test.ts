import { describe, expect, it } from "vitest";
import { classifyKafkajsError } from "../src/kafkajs-classifier.js";

describe("classifyKafkajsError — class-based shortcuts", () => {
  it("KafkaJSConnectionError → retriable", () => {
    const e = Object.assign(new Error("EHOSTUNREACH"), {
      name: "KafkaJSConnectionError",
    });
    expect(classifyKafkajsError(e)).toBe("retriable");
  });

  it("KafkaJSRequestTimeoutError → retriable", () => {
    const e = Object.assign(new Error("timed out"), {
      name: "KafkaJSRequestTimeoutError",
    });
    expect(classifyKafkajsError(e)).toBe("retriable");
  });

  it("KafkaJSNonRetriableError → fatal", () => {
    const e = Object.assign(new Error("nope"), {
      name: "KafkaJSNonRetriableError",
    });
    expect(classifyKafkajsError(e)).toBe("fatal");
  });
});

describe("classifyKafkajsError — protocol type strings", () => {
  const cases: Array<{ type: string; want: string }> = [
    { type: "NOT_LEADER_FOR_PARTITION", want: "retriable" },
    { type: "LEADER_NOT_AVAILABLE", want: "retriable" },
    { type: "UNKNOWN_TOPIC_OR_PARTITION", want: "retriable" },
    { type: "REQUEST_TIMED_OUT", want: "retriable" },
    { type: "REPLICA_NOT_AVAILABLE", want: "retriable" },
    { type: "NOT_ENOUGH_REPLICAS", want: "retriable" },
    { type: "FENCED_LEADER_EPOCH", want: "retriable" },
    { type: "CORRUPT_MESSAGE", want: "poison" },
    { type: "MESSAGE_TOO_LARGE", want: "poison" },
    { type: "INVALID_RECORD", want: "poison" },
    { type: "UNSUPPORTED_COMPRESSION_TYPE", want: "poison" },
    { type: "INVALID_PRODUCER_EPOCH", want: "fenced" },
    { type: "PRODUCER_FENCED", want: "fenced" },
    { type: "TOPIC_AUTHORIZATION_FAILED", want: "fatal" },
    { type: "CLUSTER_AUTHORIZATION_FAILED", want: "fatal" },
    { type: "SASL_AUTHENTICATION_FAILED", want: "fatal" },
  ];
  it.each(cases)("$type → $want", ({ type, want }) => {
    expect(classifyKafkajsError({ name: "KafkaJSProtocolError", type })).toBe(
      want,
    );
  });
});

describe("classifyKafkajsError — numeric code fallback", () => {
  const cases: Array<{ code: number; want: string }> = [
    { code: 3, want: "retriable" }, // UNKNOWN_TOPIC_OR_PARTITION
    { code: 5, want: "retriable" }, // LEADER_NOT_AVAILABLE
    { code: 6, want: "retriable" }, // NOT_LEADER_FOR_PARTITION
    { code: 7, want: "retriable" }, // REQUEST_TIMED_OUT
    { code: 10, want: "poison" }, // MESSAGE_TOO_LARGE
    { code: 29, want: "fatal" }, // TOPIC_AUTHORIZATION_FAILED
    { code: 47, want: "fenced" }, // INVALID_PRODUCER_EPOCH
    { code: 58, want: "fatal" }, // SASL_AUTHENTICATION_FAILED
    { code: 87, want: "poison" }, // INVALID_RECORD
  ];
  it.each(cases)("code $code → $want", ({ code, want }) => {
    expect(classifyKafkajsError({ name: "KafkaJSProtocolError", code })).toBe(
      want,
    );
  });
});

describe("classifyKafkajsError — fenced", () => {
  it("PRODUCER_FENCED is fenced, not fatal", () => {
    expect(
      classifyKafkajsError({ type: "PRODUCER_FENCED", code: 152 }),
    ).toBe("fenced");
  });

  it("INVALID_PRODUCER_EPOCH is fenced (by type)", () => {
    expect(
      classifyKafkajsError({ type: "INVALID_PRODUCER_EPOCH", code: 47 }),
    ).toBe("fenced");
  });

  it("INVALID_PRODUCER_EPOCH is fenced (by numeric code fallback)", () => {
    expect(classifyKafkajsError({ code: 47 })).toBe("fenced");
  });

  it("other fatal types stay fatal (no regression)", () => {
    expect(
      classifyKafkajsError({ type: "SASL_AUTHENTICATION_FAILED" }),
    ).toBe("fatal");
    expect(
      classifyKafkajsError({ type: "TOPIC_AUTHORIZATION_FAILED" }),
    ).toBe("fatal");
  });
});

describe("classifyKafkajsError — defaults & junk", () => {
  it("unknown protocol type falls back to retriable", () => {
    expect(
      classifyKafkajsError({ name: "KafkaJSProtocolError", type: "MADE_UP" }),
    ).toBe("retriable");
  });

  it("unknown code falls back to retriable", () => {
    expect(classifyKafkajsError({ name: "KafkaJSProtocolError", code: 9999 })).toBe(
      "retriable",
    );
  });

  it("null / undefined → retriable", () => {
    expect(classifyKafkajsError(null)).toBe("retriable");
    expect(classifyKafkajsError(undefined)).toBe("retriable");
  });

  it("plain string → retriable", () => {
    expect(classifyKafkajsError("oops")).toBe("retriable");
  });

  it("plain Error with no fields → retriable", () => {
    expect(classifyKafkajsError(new Error("oops"))).toBe("retriable");
  });
});

describe("classifyKafkajsError — review fixes", () => {
  const proto = (type: string, code: number) =>
    Object.assign(new Error(type), {
      name: "KafkaJSProtocolError",
      type,
      code,
      retriable: false,
    });

  it.each([
    ["INVALID_TXN_STATE", 48, "fatal"],
    ["TRANSACTION_COORDINATOR_FENCED", 52, "fenced"],
    ["OUT_OF_ORDER_SEQUENCE_NUMBER", 45, "fenced"],
    ["UNKNOWN_PRODUCER_ID", 59, "fenced"],
    ["RECORD_LIST_TOO_LARGE", 18, "poison"],
    ["INVALID_TOPIC_EXCEPTION", 17, "poison"],
  ])("%s → %s", (type, code, want) => {
    expect(classifyKafkajsError(proto(type, code))).toBe(want);
    // The numeric fallback agrees with the type string.
    expect(classifyKafkajsError({ code })).toBe(want);
  });

  it("KafkaJSSASLAuthenticationError → fatal", () => {
    const e = Object.assign(new Error("auth"), {
      name: "KafkaJSSASLAuthenticationError",
      retriable: false,
    });
    expect(classifyKafkajsError(e)).toBe("fatal");
  });

  it("honours kafkajs's own retriable=false flag for unmapped errors", () => {
    expect(classifyKafkajsError(proto("SOME_NEW_ERROR", 999))).toBe("fatal");
  });

  it("classifies retries-exceeded by its cause, so a transient outage stays retriable", () => {
    const cause = Object.assign(new Error("ECONNREFUSED"), {
      name: "KafkaJSConnectionError",
      retriable: true,
    });
    const e = Object.assign(new Error("retries exceeded"), {
      name: "KafkaJSNumberOfRetriesExceeded",
      retriable: false,
      cause,
    });
    expect(classifyKafkajsError(e)).toBe("retriable");
  });

  it("lock timeouts stay retriable even though kafkajs marks them non-retriable", () => {
    const e = Object.assign(new Error("lock"), {
      name: "KafkaJSLockTimeout",
      retriable: false,
    });
    expect(classifyKafkajsError(e)).toBe("retriable");
  });
});
