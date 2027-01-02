import { readFile } from "node:fs/promises";
import path from "node:path";

// The Flink Kafka connector relocates every Kafka class and system property.
const shaded = "org.apache.flink.kafka.shaded.org.apache.kafka";

const identifiers = new Set([
  "TRINO_CATALOG",
  "TRINO_SCHEMA",
  "TRINO_PAYMENTS_TABLE",
]);
const sqlString = (value) => value.replaceAll("'", "''");
const jaasString = (value) =>
  value.replaceAll("\\", "\\\\").replaceAll('"', '\\"');

export async function renderSql(name, env = process.env) {
  const required = (key) => {
    const value = env[key];
    if (!value)
      throw new Error(
        `Missing ${key}; no SQL can be submitted until all required inputs are set.`,
      );
    return value;
  };
  // A dedicated Flink identity keeps the app's key out of submitted jobs.
  if (!!env.FLINK_CLIENT_ID !== !!env.FLINK_CLIENT_SECRET)
    throw new Error("Set both FLINK_CLIENT_ID and FLINK_CLIENT_SECRET.");
  const clientKey = (part) =>
    `${env.FLINK_CLIENT_ID ? "FLINK" : "AWC"}_CLIENT_${part}`;
  const saslMechanism = () =>
    (
      env.KAFKA_FLINK_SASL_MECHANISM ||
      env.KAFKA_SASL_MECHANISM ||
      "scram-sha-512"
    ).toUpperCase();
  // Kafka 4 rejects any token URL that this JVM property doesn't list. Only
  // application-mode deployments honour per-job JVM options.
  const jvmSettings = () => {
    if (saslMechanism() !== "OAUTHBEARER") return "";
    const url = required("AWC_TOKEN_URL");
    if (/[\s'",$`\\]/.test(url))
      throw new Error("AWC_TOKEN_URL has characters a JVM option can't carry.");
    return `SET 'env.java.opts.all' = '-D${shaded}.sasl.oauthbearer.allowed.urls=${url}';`;
  };
  const kafkaSecurity = () => {
    const mechanism = saslMechanism();
    if (
      !["OAUTHBEARER", "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"].includes(
        mechanism,
      )
    )
      throw new Error("Unsupported Flink Kafka SASL mechanism.");
    const oauth = mechanism === "OAUTHBEARER";
    const jaas = oauth
      ? `${shaded}.common.security.oauthbearer.OAuthBearerLoginModule required clientId="${jaasString(required(clientKey("ID")))}" clientSecret="${jaasString(required(clientKey("SECRET")))}";`
      : required("KAFKA_JAAS_CONFIG");
    return [
      ["properties.security.protocol", "SASL_SSL"],
      ["properties.sasl.mechanism", mechanism],
      ["properties.sasl.jaas.config", jaas],
      ...(oauth
        ? [
            [
              "properties.sasl.login.callback.handler.class",
              env.KAFKA_FLINK_OAUTH_HANDLER ||
                `${shaded}.common.security.oauthbearer.OAuthBearerLoginCallbackHandler`,
            ],
            [
              "properties.sasl.oauthbearer.token.endpoint.url",
              required("AWC_TOKEN_URL"),
            ],
            // The default validator needs jose4j, which the connector omits.
            [
              "properties.sasl.oauthbearer.jwt.validator.class",
              `${shaded}.common.security.oauthbearer.ClientJwtValidator`,
            ],
          ]
        : []),
    ]
      .map(([key, value]) => `'${key}' = '${sqlString(value)}',`)
      .join("\n  ");
  };
  const template = await readFile(path.join("integrations", name), "utf8");
  return template.replace(/\$\{([A-Z_]+)\}/g, (_, key) => {
    if (key === "KAFKA_SECURITY_PROPERTIES") return kafkaSecurity();
    if (key === "FLINK_JVM_SETTINGS") return jvmSettings();
    if (key === "FLINK_ICEBERG_TOKEN_EXCHANGE") {
      const method = env.FLINK_ICEBERG_AUTH_METHOD || "access-key";
      if (!["access-key", "token-exchange"].includes(method))
        throw new Error(
          "FLINK_ICEBERG_AUTH_METHOD must be access-key or token-exchange.",
        );
      return method === "token-exchange" ? "true" : "false";
    }
    if (key === "FLINK_CREDENTIAL")
      return sqlString(
        `${required(clientKey("ID"))}:${required(clientKey("SECRET"))}`,
      );
    const value = required(key);
    if (identifiers.has(key) && !/^[A-Za-z_][A-Za-z0-9_]*$/.test(value))
      throw new Error(`Invalid SQL identifier: ${key}`);
    return identifiers.has(key) ? value : sqlString(value);
  });
}
