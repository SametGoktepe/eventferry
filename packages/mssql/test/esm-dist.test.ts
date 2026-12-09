import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

// Vitest rewrites imports, so only a plain `node` run shows how the built
// ESM entry binds the CommonJS `mssql` package. Needs `pnpm build` first.
const pkgDir = fileURLToPath(new URL("..", import.meta.url));

// A begun-looking, disconnected tx: the real `mssql.Request` must be
// constructed and then fail with the driver's own ECONNCLOSED.
const script = `
import { MssqlStore } from "@eventferry/mssql";
const store = new MssqlStore({ pool: {} });
const tx = { _acquiredConnection: {}, config: {}, connected: false };
try {
  await store.enqueue(tx, { aggregateType: "a", aggregateId: "1", topic: "t", payload: {} });
  console.log("resolved");
} catch (err) {
  console.log(err.code ?? err.message);
}
`;

describe("built ESM entry under plain Node", () => {
  it("MssqlStore.enqueue reaches the mssql driver's Request", () => {
    const out = execFileSync(
      process.execPath,
      ["--input-type=module", "-e", script],
      { cwd: pkgDir, encoding: "utf8" },
    );
    expect(out.trim()).toBe("ECONNCLOSED");
  });
});
