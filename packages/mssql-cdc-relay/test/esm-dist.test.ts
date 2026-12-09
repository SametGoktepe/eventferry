import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

// Vitest rewrites imports, so only a plain `node` run shows how the built
// ESM entry binds the CommonJS `mssql` package. Needs `pnpm build` first.
const pkgDir = fileURLToPath(new URL("..", import.meta.url));

// healthCheck binds `mssql.NVarChar(128)` before querying; the disconnected
// request then fails with the driver's own ECONNCLOSED.
const script = `
import mssql from "mssql";
import { MssqlCdcWaker } from "@eventferry/mssql-cdc-relay";
const pool = { request: () => new mssql.Request({ config: {}, connected: false }) };
try {
  await new MssqlCdcWaker({ pool }).healthCheck();
  console.log("resolved");
} catch (err) {
  console.log(err.code ?? err.message);
}
`;

describe("built ESM entry under plain Node", () => {
  it("MssqlCdcWaker.healthCheck reaches the mssql driver", () => {
    const out = execFileSync(
      process.execPath,
      ["--input-type=module", "-e", script],
      { cwd: pkgDir, encoding: "utf8" },
    );
    expect(out.trim()).toBe("ECONNCLOSED");
  });
});
