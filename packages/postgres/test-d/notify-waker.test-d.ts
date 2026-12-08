// Type-level tests. Not executed — verified by `tsc --noEmit` via
// tsconfig.test-d.json. A real `pg.Client` must satisfy NotificationConnection
// exactly as the README shows (its `connect()` resolves to the client, not void).
import { Client } from "pg";
import { PostgresNotifyWaker } from "../src/notify-waker.js";

new PostgresNotifyWaker({
  connect: () => new Client({ connectionString: "postgres://localhost/db" }),
});
