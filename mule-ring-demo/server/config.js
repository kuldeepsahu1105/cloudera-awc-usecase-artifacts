import { readFileSync } from "node:fs";

export function configFromEnv(env = process.env) {
  const host = env.HOST || "127.0.0.1";
  if (!["127.0.0.1", "localhost", "::1"].includes(host) && !env.APP_API_TOKEN) {
    throw new Error("APP_API_TOKEN is required when binding beyond loopback.");
  }
  const identifier = (value, fallback) => {
    const result = value || fallback;
    if (!/^[a-zA-Z_][a-zA-Z0-9_]*$/.test(result))
      throw new Error("Invalid Trino identifier.");
    return result;
  };
  const url = (value) => {
    if (!value) return "";
    const parsed = new URL(value);
    if (
      parsed.protocol !== "https:" ||
      parsed.username ||
      parsed.password ||
      parsed.search ||
      parsed.hash
    ) {
      throw new Error(
        "Service URLs must be HTTPS without credentials, query strings or fragments.",
      );
    }
    return parsed.toString().replace(/\/$/, "");
  };
  const mechanism = env.KAFKA_SASL_MECHANISM || "scram-sha-512";
  if (
    !["oauthbearer", "plain", "scram-sha-256", "scram-sha-512"].includes(
      mechanism,
    )
  )
    throw new Error("Unsupported Kafka SASL mechanism.");
  const brokers = (env.KAFKA_BROKERS || "")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
  if (env.PUPPYGRAPH_GREMLIN_URL) {
    const graphUrl = new URL(env.PUPPYGRAPH_GREMLIN_URL);
    if (
      graphUrl.protocol !== "wss:" ||
      graphUrl.username ||
      graphUrl.password ||
      graphUrl.search ||
      graphUrl.hash
    ) {
      throw new Error(
        "PuppyGraph Gremlin requires a wss:// TLS endpoint without embedded credentials.",
      );
    }
  }
  const authMode = env.AWC_AUTH_MODE || "access-key";
  const dataMode = env.DATA_MODE || "live";
  if (
    env.ALLOW_SAMPLE_MODE &&
    !["true", "false"].includes(env.ALLOW_SAMPLE_MODE)
  )
    throw new Error("ALLOW_SAMPLE_MODE must be true or false.");
  const allowSampleMode = env.ALLOW_SAMPLE_MODE !== "false";
  if (!["live", "sample"].includes(dataMode))
    throw new Error("DATA_MODE must be live or sample.");
  if (dataMode === "sample" && !allowSampleMode)
    throw new Error("Sample startup mode requires ALLOW_SAMPLE_MODE=true.");
  if (!["access-key", "jwt"].includes(authMode))
    throw new Error("AWC_AUTH_MODE must be access-key or jwt.");
  if (
    env.GRAPH_PROVIDER &&
    !["dummy", "puppygraph"].includes(env.GRAPH_PROVIDER)
  )
    throw new Error("GRAPH_PROVIDER must be dummy or puppygraph.");
  if (brokers.length && env.KAFKA_SSL === "false")
    throw new Error("Kafka TLS is required.");
  if (!!env.KAFKA_USERNAME !== !!env.KAFKA_PASSWORD)
    throw new Error("Set both Kafka username and password.");
  // Browser links only: origins of configured endpoints, plus optional UI URLs.
  const origin = (value) => (value ? new URL(value).origin : "");
  const consoleOrigin = origin(url(env.AWC_CONSOLE_URL || env.AWC_TOKEN_URL));
  const links = Object.fromEntries(
    Object.entries({
      console: consoleOrigin
        ? `${consoleOrigin}/admin/deployed-experiences?view=engines`
        : "",
      streaming: origin(url(env.STREAMING_API_URL)),
      harmony: env.HARMONY_URL ? `${origin(url(env.HARMONY_URL))}/docs` : "",
      lakehouse: env.TRINO_URL ? `${origin(url(env.TRINO_URL))}/ui/` : "",
      agent: url(env.AGENT_STUDIO_UI_URL),
      ranger: url(env.RANGER_UI_URL),
      graph: url(env.PUPPYGRAPH_UI_URL),
      dataviz: url(env.DATAVIZ_UI_URL),
    }).filter(([, value]) => value),
  );
  return {
    links,
    dataMode,
    allowSampleMode,
    host,
    port: Number(env.PORT || 4310),
    apiToken: env.APP_API_TOKEN || "",
    reviewer: env.REVIEWER_NAME || "Local investigator",
    dataDir: env.DATA_DIR || "./data",
    auth: {
      mode: authMode,
      url: url(env.AWC_TOKEN_URL),
      clientId: env.AWC_CLIENT_ID || "",
      clientSecret: env.AWC_CLIENT_SECRET || "",
      jwt: env.AWC_JWT || "",
    },
    kafka: {
      brokers,
      clientId: "axon-mule-workbench",
      ssl: env.KAFKA_CA_FILE
        ? { ca: [readFileSync(env.KAFKA_CA_FILE, "utf8")] }
        : true,
      ...(mechanism === "oauthbearer"
        ? { sasl: { mechanism } }
        : env.KAFKA_USERNAME
          ? {
              sasl: {
                mechanism,
                username: env.KAFKA_USERNAME,
                password: env.KAFKA_PASSWORD,
              },
            }
          : {}),
      connectionTimeout: 8000,
      requestTimeout: 15000,
      retry: { retries: 2 },
    },
    paymentsTopic: env.KAFKA_PAYMENTS_TOPIC || "axon.payments.v1",
    alertsTopic: env.KAFKA_ALERTS_TOPIC || "axon.mule-alerts.v1",
    groupId: env.KAFKA_GROUP_ID || "axon-mule-workbench",
    trino: {
      url: url(env.TRINO_URL),
      user: env.TRINO_USER || "admin",
      catalog: identifier(env.TRINO_CATALOG, "axon"),
      schema: identifier(env.TRINO_SCHEMA, "axon_fraud"),
      table: identifier(env.TRINO_PAYMENTS_TABLE, "payment_events"),
    },
    streaming: {
      apiUrl: url(env.STREAMING_API_URL),
      apiToken: env.STREAMING_API_TOKEN || "",
      projectId: env.STREAMING_PROJECT_ID || "ffffffff",
      url: url(env.STREAMING_STATUS_URL),
      token: env.STREAMING_TOKEN || "",
    },
    harmony: {
      url: url(env.HARMONY_URL),
      warehouse: env.HARMONY_WAREHOUSE || "axon",
    },
    agent: {
      apiUrl: url(env.AGENT_STUDIO_REGISTRY_URL),
      apiToken: env.AGENT_STUDIO_REGISTRY_TOKEN || "",
      url: url(env.AGENT_DRAFT_URL),
      token: env.AGENT_TOKEN || "",
      chatUrl: url(env.AGENT_CHAT_URL),
      chatModel: env.AGENT_CHAT_MODEL || "",
    },
    inference: {
      url: url(env.AI_INFERENCE_URL),
      model: env.AI_INFERENCE_MODEL || "",
      token: env.AI_INFERENCE_TOKEN || "",
    },
    graph: {
      provider: env.GRAPH_PROVIDER || "dummy",
      url: url(env.PUPPYGRAPH_ADAPTER_URL),
      token: env.PUPPYGRAPH_TOKEN || "",
      gremlinUrl: env.PUPPYGRAPH_GREMLIN_URL || "",
      username: env.PUPPYGRAPH_USERNAME || "",
      password: env.PUPPYGRAPH_PASSWORD || "",
    },
  };
}
