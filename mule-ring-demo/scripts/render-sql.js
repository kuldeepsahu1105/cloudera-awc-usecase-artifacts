import { chmod, mkdir, readFile, writeFile } from "node:fs/promises";
import path from "node:path";

const identifiers = new Set([
  "TRINO_CATALOG",
  "TRINO_SCHEMA",
  "TRINO_PAYMENTS_TABLE",
]);
const names = [
  "flink-detection.sql",
  "flink-lakehouse.sql",
  "lakehouse.sql",
  "governance.sql",
];
const rendered = [];
for (const name of names) {
  const template = await readFile(path.join("integrations", name), "utf8");
  const output = template.replace(/\$\{([A-Z_]+)\}/g, (_, key) => {
    const value = process.env[key];
    if (!value)
      throw new Error(
        `Missing ${key} in .env; no generated SQL can be submitted until all required inputs are set.`,
      );
    if (identifiers.has(key) && !/^[A-Za-z_][A-Za-z0-9_]*$/.test(value))
      throw new Error(`Invalid SQL identifier: ${key}`);
    return identifiers.has(key) ? value : value.replaceAll("'", "''");
  });
  rendered.push({ name, output });
}
await mkdir("generated", { recursive: true, mode: 0o700 });
await chmod("generated", 0o700);
for (const { name, output } of rendered) {
  const file = path.join("generated", name);
  await writeFile(file, output, { mode: 0o600 });
  await chmod(file, 0o600);
}
console.log(
  "Rendered 4 files into ignored generated/. These contain credentials; submit securely and do not commit.",
);
