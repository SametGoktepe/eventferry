/**
 * Allow only safe SQL identifier characters. Used wherever a user-supplied name
 * (schema, table) is interpolated into SQL, to prevent injection.
 *
 * The 100-character cap is engine-agnostic but also keeps embedded constraint
 * names like `CK_<table>_payload_json` within SQL Server's 128-char object
 * name limit. `label` ("schema", "table", ...) is woven into the error so the
 * caller knows which input failed validation.
 *
 * Called from the `MssqlStore` constructor AND from each top-level migration
 * export (`createMigrationSql`, `createRetentionIndexSql`) — every entrypoint
 * that interpolates an identifier must validate it.
 */
export function assertIdent(identifier: string, label: string): string {
  if (!/^[a-zA-Z_][a-zA-Z0-9_]{0,99}$/.test(identifier)) {
    throw new TypeError(
      `invalid SQL identifier '${identifier}' for ${label}: must match /^[a-zA-Z_][a-zA-Z0-9_]{0,99}$/`,
    );
  }
  return identifier;
}

/**
 * Validate a Service Broker object name (service, contract, message type).
 * These are URNs that legitimately contain `/`, so they cannot pass
 * `assertIdent`, yet the T-SQL grammar forces them into `[bracketed]` names
 * and `N'...'` literals. Used by both the setup DDL and the runtime waker.
 *
 * Allowed: printable ASCII (0x20..0x7e) MINUS the SQL grammar
 * meta-characters `'`, `;`, `[`, `]`. Rejects the SQL comment sequences
 * `--` and `/*`. Length capped at 256 (Service Broker object name limit).
 */
export function assertUrn(value: string, label: string): string {
  if (typeof value !== "string" || value.length === 0 || value.length > 256) {
    throw new TypeError(`invalid Service Broker name for ${label}: length must be 1..256`);
  }
  if (value.includes("--") || value.includes("/*")) {
    throw new TypeError(`invalid Service Broker name for ${label}: contains SQL comment sequence`);
  }
  for (let i = 0; i < value.length; i++) {
    const c = value.charCodeAt(i);
    if (c < 0x20 || c > 0x7e) {
      throw new TypeError(
        `invalid Service Broker name for ${label}: non-printable-ASCII at offset ${i}`,
      );
    }
    if (c === 0x27 /* ' */ || c === 0x3b /* ; */ || c === 0x5b /* [ */ || c === 0x5d /* ] */) {
      throw new TypeError(
        `invalid Service Broker name for ${label}: contains forbidden character at offset ${i}`,
      );
    }
  }
  return value;
}
