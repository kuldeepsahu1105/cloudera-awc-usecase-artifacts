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
const required = (key) => {
  const value = process.env[key];
  if (!value)
    throw new Error(
      `Missing ${key} in .env; no generated SQL can be submitted until all required inputs are set.`,
    );
  return value;
};
const sqlString = (value) => value.replaceAll("'", "''");
const clientKey = (part) =>
  `${process.env.FLINK_CLIENT_ID ? "FLINK" : "AWC"}_CLIENT_${part}`;
const jaasString = (value) =>
  value.replaceAll("\\", "\\\\").replaceAll('"', '\\"');
const kafkaSecurityProperties = () => {
  const mechanism = (
    process.env.KAFKA_FLINK_SASL_MECHANISM ||
    process.env.KAFKA_SASL_MECHANISM ||
    "scram-sha-512"
  ).toUpperCase();
  if (
    !["OAUTHBEARER", "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"].includes(
      mechanism,
    )
  )
    throw new Error("Unsupported Flink Kafka SASL mechanism.");
  const oauth = mechanism === "OAUTHBEARER";
  // A least-privilege Flink identity keeps the app's key out of submitted jobs.
  if (!!process.env.FLINK_CLIENT_ID !== !!process.env.FLINK_CLIENT_SECRET)
    throw new Error("Set both FLINK_CLIENT_ID and FLINK_CLIENT_SECRET.");
  const jaas = oauth
    ? `org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required clientId="${jaasString(required(clientKey("ID")))}" clientSecret="${jaasString(required(clientKey("SECRET")))}";`
    : required("KAFKA_JAAS_CONFIG");
  return [
    ["properties.security.protocol", "SASL_SSL"],
    ["properties.sasl.mechanism", mechanism],
    ["properties.sasl.jaas.config", jaas],
    ...(oauth
      ? [
          [
            "properties.sasl.login.callback.handler.class",
            "org.apache.kafka.common.security.oauthbearer.secured.OAuthBearerLoginCallbackHandler",
          ],
          [
            "properties.sasl.oauthbearer.token.endpoint.url",
            required("AWC_TOKEN_URL"),
          ],
        ]
      : []),
  ]
    .map(([key, value]) => `'${key}' = '${sqlString(value)}',`)
    .join("\n  ");
};
for (const name of names) {
  const template = await readFile(path.join("integrations", name), "utf8");
  const output = template.replace(/\$\{([A-Z_]+)\}/g, (_, key) => {
    if (key === "KAFKA_SECURITY_PROPERTIES") return kafkaSecurityProperties();
    if (key === "FLINK_CREDENTIAL")
      return sqlString(
        `${required(clientKey("ID"))}:${required(clientKey("SECRET"))}`,
      );
    const value = required(key);
    if (identifiers.has(key) && !/^[A-Za-z_][A-Za-z0-9_]*$/.test(value))
      throw new Error(`Invalid SQL identifier: ${key}`);
    return identifiers.has(key) ? value : sqlString(value);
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
