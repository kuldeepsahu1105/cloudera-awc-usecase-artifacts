import { chmod, mkdir, writeFile } from "node:fs/promises";
import path from "node:path";
import { renderSql } from "./sql-render.js";

const names = [
  "flink-detection.sql",
  "flink-lakehouse.sql",
  "flink-alerts-lakehouse.sql",
  "lakehouse.sql",
  "governance.sql",
];
const rendered = [];
for (const name of names)
  rendered.push({ name, output: await renderSql(name) });
await mkdir("generated", { recursive: true, mode: 0o700 });
await chmod("generated", 0o700);
for (const { name, output } of rendered) {
  const file = path.join("generated", name);
  await writeFile(file, output, { mode: 0o600 });
  await chmod(file, 0o600);
}
console.log(
  `Rendered ${names.length} files into ignored generated/. These contain credentials; submit securely and do not commit.`,
);
