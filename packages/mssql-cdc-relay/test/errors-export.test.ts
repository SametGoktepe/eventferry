import { describe, expect, it } from "vitest";
import * as pkg from "../src/index.js";

// Every error MssqlCdcWaker throws from start() or passes to onError.
// Imported from the package root so a missing re-export fails here.
const raised = [
  ["MssqlCdcRetentionOverrunError", () => new pkg.MssqlCdcRetentionOverrunError("dbo_outbox", "0x01", "0x02")],
  ["MssqlCdcCaptureDisabledError", () => new pkg.MssqlCdcCaptureDisabledError("dbo_outbox")],
  ["MssqlCdcWatermarkMissingError", () => new pkg.MssqlCdcWatermarkMissingError("dbo_outbox")],
  ["MssqlCdcUnsupportedEngineError", () => new pkg.MssqlCdcUnsupportedEngineError(4, "Express")],
  ["MssqlCdcReadOnlyReplicaError", () => new pkg.MssqlCdcReadOnlyReplicaError()],
  ["MssqlCdcStuckError", () => new pkg.MssqlCdcStuckError(5, "boom")],
] as const;

describe("package root error exports", () => {
  it.each(raised)("%s is exported and instanceof-matchable", (name, make) => {
    const err = make();
    expect(err).toBeInstanceOf(pkg[name]);
    expect(err).toBeInstanceOf(Error);
    expect(err.name).toBe(name);
  });
});
