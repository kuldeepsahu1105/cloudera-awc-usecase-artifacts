// Create the demo schema, Iceberg tables and graph views through Lakehouse Engine,
// then verify them. Idempotent. Usage: npm run lakehouse:setup [-- --verify]
import { configFromEnv } from "../server/config.js";
import { createTokenProvider } from "../server/auth.js";
import { queryTrino, requestJson } from "../server/services.js";
import { renderSql } from "./sql-render.js";
import { loadPrivateEnv } from "../server/private-env.js";

await loadPrivateEnv();
const config = configFromEnv();
const { catalog, schema, table } = config.trino;
const token = await createTokenProvider(config.auth, {
  request: requestJson,
}).getToken();
const query = (sql) => queryTrino({ ...config.trino, token }, sql);

if (!process.argv.includes("--verify")) {
  const sql = await renderSql("lakehouse.sql", {
    ...process.env,
    TRINO_CATALOG: catalog,
    TRINO_SCHEMA: schema,
    TRINO_PAYMENTS_TABLE: table,
  });
  for (const statement of sql
    .replace(/^--.*$/gm, "")
    .split(";")
    .map((part) => part.trim())
    .filter(Boolean)) {
    await query(statement);
    console.log(`OK  ${statement.split("\n")[0]}`);
  }
}

for (const name of [table, "mule_alerts", "case_decisions"]) {
  const qualified = `${catalog}.${schema}.${name}`;
  const [{ rows }] = await query(`SELECT count(*) AS rows FROM ${qualified}`);
  const [snapshot] = await query(
    `SELECT CAST(snapshot_id AS VARCHAR) AS id FROM ${catalog}.${schema}."${name}$snapshots" ORDER BY committed_at DESC LIMIT 1`,
  );
  console.log(
    `${qualified}: ${rows} rows, latest Iceberg snapshot ${snapshot?.id ?? "none"}`,
  );
}
