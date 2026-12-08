export * from "./module.js";
export * from "./outbox.js";
// The DI token for the relay: the exact class the module provides, even if the
// app resolves another copy of @eventferry/core.
export { Relay } from "@eventferry/core";
