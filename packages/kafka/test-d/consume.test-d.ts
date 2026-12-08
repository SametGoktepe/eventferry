// Type-level tests. Not executed — verified by `tsc --noEmit` via
// tsconfig.test-d.json. A kafkajs `eachMessage` message (whose headers may hold
// arrays for repeated keys) must be accepted as-is.
import type { EachMessagePayload } from "kafkajs";
import { decode, decodeHeaders, extractTraceContext } from "../src/consume.js";

declare const payload: EachMessagePayload;

decode(payload.message);
decodeHeaders(payload.message.headers);
extractTraceContext(payload.message.headers);
