import test from "node:test";
import assert from "node:assert/strict";
import { cp, mkdtemp, readFile, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { once } from "node:events";
import { syntheticBatch, paymentSchema, AppError } from "../server/domain.js";
import { createStore, ingest } from "../server/store.js";
import { createApp } from "../server/app.js";
import { configFromEnv } from "../server/config.js";
import { createServices, queryTrino, requestJson } from "../server/services.js";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { fileURLToPath } from "node:url";
import { createTokenProvider } from "../server/auth.js";
import { analyzeGraph, dummyGraph } from "../server/graph.js";
import { paymentView } from "../src/table.ts";

const payments = syntheticBatch(new Date("2026-12-30T12:00:30.000Z"), "test");
const alert = {
  alert_id: "ALERT-test",
  account_id: "SYN-A100",
  rule: "FAN_OUT",
  window_start: "2026-12-30 12:00:00",
  window_end: "2026-12-30 12:01:00",
  payment_count: 6,
  counterparty_count: 6,
  total_amount: 27000,
  severity: "high",
  synthetic: true,
};
const metadata = {
  source: "Harmony Catalog",
  qualified_name: "axon.axon_fraud.payment_events",
  owner: "demo-team",
  classification: ["synthetic"],
  lineage: ["CSM → CSA → Harmony"],
};

async function fixture(t, overrides = {}, token = "") {
  const directory = await mkdtemp(path.join(tmpdir(), "axon-test-"));
  const store = await createStore(directory);
  const calls = [];
  const services = {
    health: async () => [],
    publish: async (rows) => {
      calls.push("publish");
      return { accepted: rows.length };
    },
    evidence: async () => {
      calls.push("evidence");
      return payments;
    },
    metadata: async () => {
      calls.push("metadata");
      return metadata;
    },
    graph: async (rows, account) => {
      calls.push("graph");
      return dummyGraph(rows, account);
    },
    draft: async (evidence) => {
      calls.push("agent");
      assert.equal(evidence.graph.provider, "dummy");
      assert.equal(evidence.graph.cycles.length, 6);
      return {
        narrative:
          "A controlled synthetic evidence-grounded draft requiring human review. No criminal intent is inferred.",
        model: "test-model",
        invocation_id: "test-invocation",
      };
    },
    ...overrides,
  };
  const config = {
    ...configFromEnv({}),
    apiToken: token,
    reviewer: "Configured investigator",
  };
  const server = createApp({ config, store, services }).listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(async () => {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
    await rm(directory, { recursive: true, force: true });
  });
  const base = `http://127.0.0.1:${server.address().port}`;
  const api = async (route, body, extraHeaders = {}) => {
    const response = await fetch(`${base}/api${route}`, {
      method: body === undefined ? "GET" : "POST",
      headers: {
        ...(body === undefined ? {} : { "Content-Type": "application/json" }),
        ...extraHeaders,
      },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    return { status: response.status, data: await response.json() };
  };
  return { store, services, api, calls, directory, base };
}

test("synthetic batch has directed counterparties, valid unique IDs and a bounded ring", () => {
  assert.equal(payments.length, 24);
  assert.equal(new Set(payments.map((p) => p.event_id)).size, 24);
  payments.forEach((payment) =>
    assert.deepEqual(paymentSchema.parse(payment), payment),
  );
  const graph = dummyGraph(payments, "SYN-A100");
  assert.equal(graph.provider, "dummy");
  assert.equal(graph.cycles.length, 6);
  assert.ok(
    graph.cycles.every(
      (cycle) => cycle[0] === "SYN-A100" && cycle.at(-1) === "SYN-A100",
    ),
  );
  assert.equal(
    dummyGraph(
      payments.filter((p) => p.source_account_id !== "SYN-C300"),
      "SYN-A100",
    ).cycles.length,
    0,
  );
});

test("table search, filter and numeric sort never mutate source payments", () => {
  const original = JSON.stringify(payments);
  const view = paymentView(payments, "syn-b", "mobile", "amount", true);
  assert.ok(view.length > 0);
  assert.ok(
    view.every(
      (p) =>
        p.channel === "mobile" &&
        `${p.source_account_id} ${p.destination_account_id}`
          .toLowerCase()
          .includes("syn-b"),
    ),
  );
  assert.deepEqual(
    view.map((p) => p.amount),
    view.map((p) => p.amount).toSorted((a, b) => a - b),
  );
  assert.equal(JSON.stringify(payments), original);
  assert.equal(
    paymentView(payments, "nonexistent-account", "all", "event_time", false)
      .length,
    0,
  );
});

test("unconfigured live services fail visibly without substituting fake data", async (t) => {
  const { api, store } = await fixture(t, {
    publish: async () => {
      throw new AppError(503, "Streams Messaging is not configured.");
    },
  });

  assert.equal((await api("/state")).data.alerts.length, 0);
  assert.equal((await api("/payments/preview", {})).data.payments.length, 24);
  assert.equal(store.snapshot().payments.length, 0);
  const result = await api("/payments/publish", { payments });
  assert.equal(result.status, 503);
  assert.match(result.data.error, /not configured/);
  assert.equal(store.snapshot().published.length, 0);
  assert.equal(
    (await api("/cases/draft", { alert_id: alert.alert_id })).status,
    404,
  );
});

test("setup guide API returns the JSON contract expected by the app", async (t) => {
  const { api } = await fixture(t);
  const result = await api("/guide");
  assert.equal(result.status, 200);
  assert.match(result.data.markdown, /^# Set up, integrate and run/);
  assert.match(result.data.markdown, /Cloudera Streams Messaging \(CSM\)/);
  assert.match(result.data.markdown, /Cloudera Streaming Analytics \(CSA\)/);
});

test("full orchestration requires graph enrichment before agent draft and persists human approval", async (t) => {
  const { api, store, calls, directory } = await fixture(t);
  await ingest(store, "alerts", alert);
  const result = await api("/cases/draft", { alert_id: alert.alert_id });
  assert.equal(result.status, 201);
  assert.equal(result.data.status, "draft");
  assert.deepEqual(calls, ["evidence", "metadata", "graph", "agent"]);
  const caseId = result.data.case_id;
  assert.equal(
    (await api(`/cases/${caseId}/approve`, { note: "short" })).status,
    400,
  );
  assert.equal(
    (
      await api(`/cases/${caseId}/approve`, {
        note: "Reviewed evidence.",
        reviewer: "Spoofed user",
      })
    ).status,
    400,
  );
  const approved = await api(`/cases/${caseId}/approve`, {
    note: "Reviewed synthetic evidence and graph limitations.",
  });
  assert.equal(approved.status, 200);
  assert.equal(approved.data.approval.reviewer, "Configured investigator");
  assert.equal(
    (
      await api(`/cases/${caseId}/approve`, {
        note: "Duplicate approval attempt.",
      })
    ).status,
    409,
  );
  const restored = await createStore(directory);
  assert.equal(restored.snapshot().cases[0].status, "approved");
  assert.equal(restored.snapshot().cases[0].evidence.graph.provider, "dummy");
});

test("empty governed evidence or failed graph/agent creates no case", async (t) => {
  for (const overrides of [
    { evidence: async () => [] },
    {
      graph: async () => {
        throw new AppError(502, "PuppyGraph failed; no fallback.");
      },
    },
    {
      draft: async () => {
        throw new AppError(502, "Agent Studio failed; no fallback.");
      },
    },
  ]) {
    const { api, store } = await fixture(t, overrides);
    await ingest(store, "alerts", alert);
    const result = await api("/cases/draft", { alert_id: alert.alert_id });
    assert.ok([409, 502].includes(result.status));
    assert.equal(store.snapshot().cases.length, 0);
  }
});

test("publishing rejects duplicate IDs and consumes records only through actual ingestion", async (t) => {
  const { api, store, calls } = await fixture(t);
  assert.equal(
    (await api("/payments/publish", { payments: [payments[0], payments[0]] }))
      .status,
    400,
  );
  assert.equal((await api("/payments/publish", { payments })).status, 200);
  assert.equal((await api("/payments/publish", { payments })).status, 409);
  assert.deepEqual(calls, ["publish"]);
  assert.equal(store.snapshot().payments.length, 0);
  await Promise.all([
    ingest(store, "payments", payments[0]),
    ingest(store, "payments", payments[0]),
  ]);
  assert.equal(store.snapshot().payments.length, 1);
});

test("remote app auth and same-origin protections reject unauthenticated writes", async (t) => {
  assert.throws(() => configFromEnv({ HOST: "0.0.0.0" }), /APP_API_TOKEN/);
  const { api } = await fixture(t, {}, "test-only-secret");
  assert.equal((await api("/state")).status, 401);
  assert.equal(
    (
      await api("/state", undefined, {
        Authorization: "Bearer test-only-secret",
      })
    ).status,
    200,
  );
  assert.equal(
    (
      await api(
        "/payments/preview",
        {},
        {
          Authorization: "Bearer test-only-secret",
          Origin: "https://other.invalid",
        },
      )
    ).status,
    403,
  );
});

test("AWC access-key exchange is default, refreshes before expiry and coalesces concurrent calls", async () => {
  let timestamp = 0;
  let exchanges = 0;
  const config = {
    mode: "access-key",
    url: "https://awc.example/token",
    clientId: "test-id",
    clientSecret: "test-secret",
  };
  const provider = createTokenProvider(config, {
    now: () => timestamp,
    request: async (url, options) => {
      exchanges++;
      assert.equal(url, config.url);
      assert.equal(options.method, "POST");
      assert.equal(options.body, "grant_type=client_credentials");
      assert.equal(
        options.headers.Authorization,
        `Basic ${Buffer.from("test-id:test-secret").toString("base64")}`,
      );
      return {
        access_token: `token-${exchanges}`,
        token_type: "Bearer",
        expires_in: 3600,
      };
    },
  });
  assert.deepEqual(
    await Promise.all([
      provider.getToken(),
      provider.getToken(),
      provider.getToken(),
    ]),
    ["token-1", "token-1", "token-1"],
  );
  timestamp = 3539000;
  assert.equal(await provider.getToken(), "token-1");
  timestamp = 3540000;
  assert.equal(await provider.getToken(), "token-2");
  assert.equal(exchanges, 2);
});

test("JWT is an explicit alternative and failed exchange does not silently fall back", async () => {
  let calls = 0;
  const fallback = createTokenProvider(
    { mode: "jwt", jwt: "test-jwt" },
    {
      request: async () => {
        calls++;
      },
    },
  );
  assert.equal(await fallback.getToken(), "test-jwt");
  assert.equal(calls, 0);
  const missing = createTokenProvider(
    { mode: "access-key", jwt: "must-not-use" },
    {},
  );
  await assert.rejects(missing.getToken(), /AWC_TOKEN_URL/);
  const failing = createTokenProvider(
    {
      mode: "access-key",
      url: "https://example.invalid",
      clientId: "id",
      clientSecret: "secret",
      jwt: "must-not-use",
    },
    {
      request: async () => {
        throw new AppError(502, "Exchange failed");
      },
    },
  );
  await assert.rejects(failing.getToken(), /Exchange failed/);
  await assert.rejects(failing.getToken(), /Exchange failed/);
});

test("Trino collects paginated rows, surfaces errors, and refuses token-bearing cross-origin pagination", async () => {
  const config = {
    url: "https://trino.example",
    token: "test-token",
    user: "demo",
  };
  let calls = 0;
  const rows = await queryTrino(config, "SELECT event_id", async () =>
    ++calls === 1
      ? { nextUri: "https://trino.example/v1/next" }
      : { columns: [{ name: "event_id" }], data: [["SYN-1"]] },
  );
  assert.deepEqual(rows, [{ event_id: "SYN-1" }]);
  await assert.rejects(
    queryTrino(config, "SELECT 1", async () => ({
      error: { message: "private upstream detail" },
    })),
    /Trino query failed/,
  );
  await assert.rejects(
    queryTrino(config, "SELECT 1", async () => ({
      nextUri: "https://another.example/steal",
    })),
    /changed origin/,
  );
});

test("JSON service adapter rejects SSO redirects and HTML success pages", async (t) => {
  const savedFetch = globalThis.fetch;
  t.after(() => {
    globalThis.fetch = savedFetch;
  });
  globalThis.fetch = async () =>
    new Response("", {
      status: 302,
      headers: { location: "https://sso.example" },
    });
  await assert.rejects(requestJson("https://service.example"), /HTTP 302/);
  globalThis.fetch = async () =>
    new Response("<html>sign in</html>", {
      headers: { "content-type": "text/html" },
    });
  await assert.rejects(requestJson("https://service.example"), /SSO page/);
});

test("graph provider never falls back and rejects unsupported cycle claims", async () => {
  await assert.rejects(
    analyzeGraph({ provider: "puppygraph" }, payments, "SYN-A100"),
    /No automatic dummy fallback/,
  );
  const result = dummyGraph(payments, "SYN-A100");
  await assert.rejects(
    analyzeGraph(
      { provider: "puppygraph", url: "https://graph.example" },
      payments,
      "SYN-A100",
      async () => ({
        ...result,
        provider: "puppygraph",
        cycles: [["SYN-A100", "INVENTED", "SYN-A100"]],
      }),
    ),
    /not supported/,
  );
});

test("persisted state corruption is an explicit startup failure", async (t) => {
  const { directory } = await fixture(t);
  const { writeFile } = await import("node:fs/promises");
  await writeFile(
    path.join(directory, "workbench.json"),
    '{"not":"a valid state"}',
  );
  await assert.rejects(createStore(directory), /Invalid persisted/);
  assert.match(
    await readFile(path.join(directory, "workbench.json"), "utf8"),
    /not/,
  );
});

test("native Harmony adapter discovers prefix and reads actual table metadata with exchanged bearer auth", async () => {
  const config = configFromEnv({
    AWC_TOKEN_URL: "https://awc.example/token",
    AWC_CLIENT_ID: "test-id",
    AWC_CLIENT_SECRET: "test-secret",
    HARMONY_URL: "https://harmony.example/api/catalog",
    HARMONY_WAREHOUSE: "axon",
  });
  const calls = [];
  const services = createServices(
    config,
    {},
    {
      request: async (url, options) => {
        calls.push(url);
        if (url === config.auth.url)
          return {
            access_token: "test-bearer",
            token_type: "Bearer",
            expires_in: 3600,
          };
        assert.equal(options.token, "test-bearer");
        if (url.includes("/v1/config?"))
          return { defaults: {}, overrides: { prefix: "catalog/axon" } };
        return {
          metadata: {
            "table-uuid": "test-table-uuid",
            properties: {
              owner: "demo-team",
              classification: "synthetic,financial-demo",
              "axon.lineage": '["CSM","CSA","Harmony"]',
            },
          },
        };
      },
    },
  );
  const result = await services.metadata();
  assert.equal(result.qualified_name, "axon.axon_fraud.payment_events");
  assert.equal(result.source, "Harmony Catalog");
  assert.deepEqual(result.lineage, ["CSM", "CSA", "Harmony"]);
  assert.ok(
    calls.includes(
      "https://harmony.example/api/catalog/v1/catalog/axon/namespaces/axon_fraud/tables/payment_events",
    ),
  );
});

test("AWC SQL renderer requires inputs, renders all artifacts and keeps secret-bearing output private", async (t) => {
  const directory = await mkdtemp(path.join(tmpdir(), "axon-render-test-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const root = fileURLToPath(new URL("../", import.meta.url));
  await cp(
    path.join(root, "integrations"),
    path.join(directory, "integrations"),
    { recursive: true },
  );
  const run = promisify(execFile);
  const script = path.join(root, "scripts/render-sql.js");
  await assert.rejects(
    run(process.execPath, [script], { cwd: directory, env: {} }),
    /Missing/,
  );
  const env = {
    KAFKA_PAYMENTS_TOPIC: "test.payments",
    KAFKA_ALERTS_TOPIC: "test.alerts",
    KAFKA_BROKERS: "broker.example:9093",
    KAFKA_FLINK_SASL_MECHANISM: "SCRAM-SHA-512",
    KAFKA_JAAS_CONFIG: "test-jaas",
    HARMONY_URL: "https://harmony.example/api/catalog",
    HARMONY_WAREHOUSE: "axon",
    AWC_TOKEN_URL: "https://awc.example/token",
    AWC_CLIENT_ID: "test-id",
    AWC_CLIENT_SECRET: "test-only-not-a-credential",
    TRINO_CATALOG: "axon",
    TRINO_SCHEMA: "axon_fraud",
    TRINO_PAYMENTS_TABLE: "payment_events",
    DEMO_DATA_OWNER: "Demo team's owner",
  };
  await run(process.execPath, [script], { cwd: directory, env });
  for (const name of [
    "flink-detection.sql",
    "flink-lakehouse.sql",
    "lakehouse.sql",
    "governance.sql",
  ]) {
    const file = path.join(directory, "generated", name);
    assert.doesNotMatch(await readFile(file, "utf8"), /\$\{/);
    assert.equal((await stat(file)).mode & 0o777, 0o600);
  }
  assert.match(
    await readFile(path.join(directory, "generated/governance.sql"), "utf8"),
    /team''s/,
  );
  await assert.rejects(
    run(process.execPath, [script], {
      cwd: directory,
      env: { ...env, TRINO_SCHEMA: "bad;DROP" },
    }),
    /Invalid SQL identifier/,
  );
});
