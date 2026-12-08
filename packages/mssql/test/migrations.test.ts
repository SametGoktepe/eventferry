import { describe, expect, it } from "vitest";
import { createServiceBrokerSetupSql } from "../src/migrations.js";

describe("createServiceBrokerSetupSql", () => {
  it.each(["serviceName", "initiatorServiceName", "contractName", "messageTypeName"])(
    "rejects a %s that could break out of its [bracketed] / N'...' slot",
    (field) => {
      expect(() =>
        createServiceBrokerSetupSql({ [field]: "//x]; DROP TABLE dbo.outbox; --" }),
      ).toThrow(new RegExp(field));
    },
  );

  it("accepts the default //eventferry/... URNs", () => {
    expect(createServiceBrokerSetupSql()).toContain("//eventferry/outbox/WakerContract");
  });

  it("stops before creating broker objects when the broker could not be enabled", () => {
    const sql = createServiceBrokerSetupSql();
    const enable = sql.indexOf("EXEC sp_executesql @enableBrokerSql");
    const guard = sql.indexOf("Service Broker could not be enabled");
    const firstCreate = sql.indexOf("CREATE MESSAGE TYPE");
    expect(enable).toBeGreaterThan(-1);
    expect(guard).toBeGreaterThan(enable);
    expect(guard).toBeLessThan(firstCreate);
    expect(sql.slice(guard, firstCreate)).toMatch(/RETURN;/);
  });

  it("enables the broker without rolling back other sessions' transactions", () => {
    const sql = createServiceBrokerSetupSql();
    expect(sql).toMatch(/SET ENABLE_BROKER WITH NO_WAIT/);
    expect(sql).not.toMatch(/ROLLBACK IMMEDIATE/);
  });
});
