import test from "node:test";
import assert from "node:assert/strict";
import { cp, mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { once } from "node:events";
import { syntheticBatch, paymentSchema, AppError } from "../server/domain.js";
import { createStore, ingest } from "../server/store.js";
import { createApp } from "../server/app.js";
import { configFromEnv } from "../server/config.js";
import { createServices, queryTrino, requestJson } from "../server/services.js";
import { execFile, spawn } from "node:child_process";
import { promisify } from "node:util";
import { fileURLToPath } from "node:url";
import { createTokenProvider } from "../server/auth.js";
import { runStudioAgent } from "../server/agent-studio.js";
import { analyzeGraph, dummyGraph } from "../server/graph.js";
import { paymentView, paymentsCsv } from "../src/table.ts";
import {
  createSampleServices,
  initializeSample,
  sampleAlerts,
} from "../server/sample.js";
import { guideSections, sectionId } from "../src/guide.ts";
import {
  accountAnalytics,
  alertAnalytics,
  paymentAnalytics,
} from "../src/analytics.ts";

test("flink:key store reaches its hidden prompt", async () => {
  const directory = await mkdtemp(path.join(tmpdir(), "flink-key-"));
  const child = spawn(
    process.execPath,
    [fileURLToPath(new URL("../scripts/flink-key.js", import.meta.url)), "store"],
    {
      cwd: directory,
      env: {
        ...process.env,
        FLINK_KEY_FILE: path.join(directory, "key.json"),
      },
    },
  );
  let output = "";
  try {
    for (const stream of [child.stdout, child.stderr])
      stream.on("data", (chunk) => {
        output += chunk;
        if (output.includes("client ID (hidden)")) child.kill();
      });
    await once(child, "close", { signal: AbortSignal.timeout(10000) });
    assert.match(output, /client ID \(hidden\)/);
  } finally {
    child.kill();
    await rm(directory, { recursive: true, force: true });
  }
});

test("flink:jobs check signs in from an ordinary terminal without submitting", async () => {
  const directory = await mkdtemp(path.join(tmpdir(), "flink-jobs-"));
  const origin = "https://awc.example.test";
  // Preloaded into the child: logs each request and answers it locally.
  const stub = `globalThis.fetch = async (url, options = {}) => {
    console.log("REQ", options.method || "GET", url, options.headers.Authorization);
    return new Response(JSON.stringify(String(url).endsWith("/token")
      ? { access_token: "t", token_type: "Bearer", expires_in: 3600 }
      : { jobs: [] }), { headers: { "Content-Type": "application/json" } });
  };`;
  try {
    await cp(
      fileURLToPath(new URL("../integrations", import.meta.url)),
      path.join(directory, "integrations"),
      { recursive: true },
    );
    await mkdir(path.join(directory, "data"));
    for (const [file, prefix, name] of [
      ["private-awc-runtime.json", "AWC", "app"],
      ["private-flink-runtime.json", "FLINK", "flink"],
    ])
      await writeFile(
        path.join(directory, "data", file),
        JSON.stringify({
          [`${prefix}_CLIENT_ID`]: `${name}-id`,
          [`${prefix}_CLIENT_SECRET`]: `${name}-secret`,
        }),
        { mode: 0o600 },
      );
    const { stdout } = await promisify(execFile)(
      process.execPath,
      [
        "--import",
        `data:text/javascript,${encodeURIComponent(stub)}`,
        fileURLToPath(new URL("../scripts/flink-jobs.js", import.meta.url)),
        "check",
      ],
      {
        cwd: directory,
        env: {
          PATH: process.env.PATH,
          AWC_TOKEN_URL: `${origin}/token`,
          STREAMING_API_URL: origin,
          KAFKA_BROKERS: "broker:9093",
          KAFKA_SASL_MECHANISM: "oauthbearer",
          TRINO_CATALOG: "c",
          TRINO_SCHEMA: "s",
          HARMONY_URL: origin,
          HARMONY_WAREHOUSE: "w",
          DEMO_DATA_OWNER: "o",
        },
      },
    );
    assert.match(stdout, /Nothing was submitted/);
    assert.doesNotMatch(stdout, /secret/);
    const basic = (pair) => `Basic ${Buffer.from(pair).toString("base64")}`;
    const jobs = `REQ GET ${origin}/api/v2/projects/ffffffff/jobs Bearer t`;
    assert.deepEqual(
      stdout.split("\n").filter((line) => line.startsWith("REQ")),
      [
        `REQ POST ${origin}/token ${basic("app-id:app-secret")}`,
        `REQ POST ${origin}/token ${basic("flink-id:flink-secret")}`,
        jobs,
        jobs,
        jobs,
      ],
    );
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("flink:jobs update-auth updates a stopped job in place and preserves its SQL and settings", async (t) => {
  const directory = await mkdtemp(path.join(tmpdir(), "flink-update-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const stub = `
    let job = {
      job_id: 7, name: "axon_mule_payments_lakehouse",
      state: process.env.TEST_RUNNING ? "RUNNING" : "STOPPED",
      sql: "CREATE CATALOG axon WITH (\\n  'credential' = 'keep-private',\\n  'oauth2-server-uri' = 'https://token.example.test',\\n  'custom-option' = 'preserve'" +
        (process.env.TEST_EXISTING ? ",\\n  'token-exchange-enabled' = 'false'" : "") + "\\n);",
      runtime_config: { execution_mode: "APPLICATION", parallelism: 3 },
      checkpoint_config: { marker: "keep" }, kubernetes_config: null,
      autoscaler_config: null, mv_config: null, mv_endpoints: []
    };
    globalThis.setTimeout = (fn) => { queueMicrotask(fn); return 1; };
    let flinkRunning = Boolean(process.env.TEST_LOST);
    globalThis.fetch = async (url, options = {}) => {
      const method = options.method || "GET";
      const route = new URL(url).pathname;
      const body = options.body ? JSON.parse(options.body) : null;
      const json = (value) => new Response(JSON.stringify(value));
      if (process.env.TEST_LOST && route.endsWith("/jobs/overview"))
        return json({ jobs: [{ jid: "abc", state: flinkRunning ? "RUNNING" : "CANCELED" }] });
      if (method === "PATCH") {
        console.log("CANCEL", route);
        flinkRunning = process.env.TEST_LOST === "stuck";
        return json({});
      }
      if (route.endsWith("/stop")) return json({});
      if (method === "PUT") {
        if (process.env.TEST_PUT_FAIL)
          return new Response("keep-private", { status: 500 });
        console.log("PUT", JSON.stringify({
          sqlPreserved: body.sql.includes("'custom-option' = 'preserve'") &&
            body.sql.includes("'credential' = 'keep-private'"),
          defaultRenewal: body.sql.includes("'token-exchange-enabled' = 'false'"),
          exchangeRenewal: body.sql.includes("'token-exchange-enabled' = 'true'"),
          propertyCount: (body.sql.match(/token-exchange-enabled/g) || []).length,
          parallelism: body.job_config.runtime_config.parallelism,
          checkpoint: body.job_config.checkpoint_config.marker
        }));
        job.sql = body.sql;
      } else if (method === "POST") {
        console.log("EXECUTE", route);
        job.state = "RUNNING";
      }
      const result = route.endsWith("/jobs") ? { jobs: [job] } :
        route.endsWith("/execute") ? { responses: [] } : job;
      return new Response(JSON.stringify(result), { headers: { "Content-Type": "application/json" } });
    };
  `;
  const run = ({ running = false, existing = false, putFail = false, lost, method, command = "update-auth" } = {}) =>
    promisify(execFile)(
      process.execPath,
      [
        "--import",
        `data:text/javascript,${encodeURIComponent(stub)}`,
        fileURLToPath(new URL("../scripts/flink-jobs.js", import.meta.url)),
        command,
        "payments",
      ],
      {
        cwd: directory,
        env: {
          PATH: process.env.PATH,
          AWC_AUTH_MODE: "jwt",
          AWC_JWT: "test-token",
          STREAMING_API_URL: "https://awc.example.test",
          FLINK_CLIENT_ID: "test-key",
          FLINK_CLIENT_SECRET: "test-secret",
          ...(running ? { TEST_RUNNING: "true" } : {}),
          ...(existing ? { TEST_EXISTING: "true" } : {}),
          ...(putFail ? { TEST_PUT_FAIL: "true" } : {}),
          ...(method ? { FLINK_ICEBERG_AUTH_METHOD: method } : {}),
          ...(lost ? { TEST_LOST: lost } : {}),
        },
      },
    );
  const { stdout } = await run();
  assert.match(stdout, /"sqlPreserved":true,"defaultRenewal":true,"exchangeRenewal":false,"propertyCount":1,"parallelism":3,"checkpoint":"keep"/);
  assert.match(stdout, /EXECUTE \/internal\/job\/7\/execute/);
  assert.match(stdout, /existing job ID retained/);
  const alternative = await run({ existing: true, method: "token-exchange" });
  assert.match(alternative.stdout, /"defaultRenewal":false,"exchangeRenewal":true,"propertyCount":1/);
  await assert.rejects(run({ running: true }), (error) => {
    assert.match(error.stderr, /job is RUNNING; nothing was changed\. Run 'npm run flink:jobs -- stop payments'/);
    assert.doesNotMatch(error.stdout, /PUT|EXECUTE/);
    return true;
  });
  await assert.rejects(run({ method: "invalid" }), (error) => {
    assert.match(error.stderr, /must be access-key or token-exchange/);
    assert.doesNotMatch(error.stdout, /PUT|EXECUTE/);
    return true;
  });
  await assert.rejects(run({ putFail: true }), (error) => {
    assert.match(error.stderr, /HTTP 500/);
    assert.doesNotMatch(error.stderr, /keep-private/);
    assert.doesNotMatch(error.stdout, /EXECUTE/);
    return true;
  });
  await assert.rejects(run({ command: "deploy" }), (error) => {
    assert.match(error.stderr, /deploy will not delete it/);
    assert.doesNotMatch(error.stdout, /PUT|EXECUTE/);
    return true;
  });
  const started = await run({ command: "start" });
  assert.match(started.stdout, /EXECUTE \/internal\/job\/7\/execute/);
  assert.doesNotMatch(started.stdout, /PUT/);
  // CSA's stop is ignored here, so only a Flink cancel ends the job.
  const stopped = await run({ command: "stop", lost: "true" });
  assert.match(stopped.stdout, /CANCEL \/flink-dashboard\/7\/jobs\/abc[\s\S]*payments: stopped/);
  await assert.rejects(run({ command: "stop", lost: "stuck" }), /not confirmed stopped/);
  const untouched = await run({ command: "start", lost: "true" });
  assert.match(untouched.stdout, /already running/);
  assert.doesNotMatch(untouched.stdout, /EXECUTE/);
});

test("dns:private only creates missing Kafka records, and only when confirmed", async (t) => {
  const directory = await mkdtemp(path.join(tmpdir(), "private-dns-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const calls = path.join(directory, "calls.json");
  const record = (label) => ({
    Name: `${label}.csm.demo.example.`,
    Type: "A",
    AliasTarget: { DNSName: "lb.example.", HostedZoneId: "Z", EvaluateTargetHealth: true },
  });
  const zone = (id, PrivateZone) => ({
    Id: `/hostedzone/${id}`,
    Name: "demo.example.",
    Config: { PrivateZone },
  });
  // A stand-in for the AWS CLI that records any change it is asked to make.
  await writeFile(
    path.join(directory, "aws"),
    `#!${process.execPath}
const args = process.argv.slice(2);
const out = (value) => console.log(JSON.stringify(value));
if (args[1] === "list-hosted-zones") out(${JSON.stringify({ HostedZones: [zone("PUB", false), zone("PRV", true)] })});
else if (args[1] === "list-resource-record-sets")
  out({ ResourceRecordSets: args.includes("/hostedzone/PUB")
    ? ${JSON.stringify(["kafka", "kafka-0-broker", "kafka-ui", "other"].map(record))}
    : ${JSON.stringify([record("kafka")])} });
else {
  require("fs").writeFileSync(${JSON.stringify(calls)}, args[args.indexOf("--change-batch") + 1]);
  out({ ChangeInfo: { Id: "C1", Status: "PENDING" } });
}
`,
    { mode: 0o755 },
  );
  const run = (...args) =>
    promisify(execFile)(
      process.execPath,
      [fileURLToPath(new URL("../scripts/private-dns.js", import.meta.url)), ...args],
      {
        cwd: directory,
        env: {
          PATH: `${directory}:${process.env.PATH}`,
          KAFKA_BROKERS: "kafka.csm.demo.example:8443",
        },
      },
    );
  await assert.rejects(run("check"), (error) => error.code === 2);
  await assert.rejects(run("apply"), /Add --yes/);
  await assert.rejects(stat(calls), /ENOENT/);
  await run("apply", "--yes");
  assert.deepEqual(
    JSON.parse(await readFile(calls, "utf8")).Changes,
    [{ Action: "CREATE", ResourceRecordSet: record("kafka-0-broker") }],
  );
});

test("account analytics ranks accounts and counts only links between them", () => {
  const pay = (source_account_id, destination_account_id, amount) => ({
    source_account_id,
    destination_account_id,
    amount,
  });
  const rows = [pay("A", "B", 100), pay("A", "B", 100), pay("B", "C", 5)];
  const result = accountAnalytics(rows, 2);
  assert.deepEqual(result.flows, [
    { account: "B", in: 200, out: 5 },
    { account: "A", in: 0, out: 200 },
  ]);
  assert.deepEqual(result.matrix, [
    [0, 0],
    [2, 0],
  ]);
  assert.deepEqual(accountAnalytics([]).flows, []);
});

test("alert charts keep fan-in and fan-out apart and order windows", () => {
  const signal = (account_id, rule, window_start, total_amount) => ({
    account_id,
    rule,
    window_start,
    total_amount,
  });
  const result = alertAnalytics([
    signal("A", "FAN_OUT", "2027-01-01 10:01:00", 10),
    signal("B", "FAN_IN", "2027-01-01 10:00:00", 50),
    signal("A", "FAN_IN", "2027-01-01 10:01:00", 20),
  ]);
  assert.deepEqual(result.flagged, [
    { account: "B", FAN_IN: 50, FAN_OUT: 0 },
    { account: "A", FAN_IN: 20, FAN_OUT: 10 },
  ]);
  assert.deepEqual(result.timeline, [
    { start: "2027-01-01 10:00:00", FAN_IN: 1, FAN_OUT: 0 },
    { start: "2027-01-01 10:01:00", FAN_IN: 1, FAN_OUT: 1 },
  ]);
  assert.deepEqual(alertAnalytics([]).timeline, []);
});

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

async function fixture(t, overrides = {}, token = "", configOverrides = {}) {
  const directory = await mkdtemp(path.join(tmpdir(), "axon-test-"));
  const store = await createStore(directory);
  const sampleStore = await createStore(path.join(directory, "sample"));
  await initializeSample(sampleStore);
  const sampleServices = createSampleServices(sampleStore);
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
    ...configOverrides,
  };
  const server = createApp({
    config,
    store,
    services,
    sampleStore,
    sampleServices,
  }).listen(0, "127.0.0.1");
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
  return { store, services, sampleStore, api, calls, directory, base };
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

test("filtered CSV retains mode provenance, escapes spreadsheet formulas and preserves source rows", () => {
  const rows = [{ ...payments[0], source_account_id: "=unsafe,cell" }];
  const original = JSON.stringify(rows);
  const csv = paymentsCsv(rows, "sample-stream");
  assert.match(csv, /^"data_mode","event_id"/);
  assert.match(csv, /"sample-stream"/);
  assert.match(csv, /"'=unsafe,cell"/);
  assert.equal(csv.split("\r\n").length, 2);
  assert.equal(JSON.stringify(rows), original);
});

test("source facts count distinct accounts and directed links without multiplying repeated transfers", () => {
  const rows = [
    {
      ...payments[0],
      source_account_id: "SYN-A",
      destination_account_id: "SYN-B",
      amount: 10,
    },
    {
      ...payments[1],
      source_account_id: "SYN-A",
      destination_account_id: "SYN-B",
      amount: 30,
    },
    {
      ...payments[2],
      source_account_id: "SYN-B",
      destination_account_id: "SYN-A",
      amount: 20,
    },
  ];
  const result = paymentAnalytics(rows);
  assert.equal(result.paymentCount, 3);
  assert.equal(result.accountCount, 2);
  assert.equal(result.linkCount, 2);
  assert.equal(result.averageAmount, 20);
  const empty = paymentAnalytics([]);
  assert.equal(empty.accountCount, 0);
  assert.equal(empty.linkCount, 0);
  assert.equal(empty.averageAmount, null);
});

test("BI aggregates conserve payment count and volume across shares, intervals and heatmap cells", () => {
  const original = JSON.stringify(payments);
  const result = paymentAnalytics(payments);
  assert.equal(
    result.channels.reduce((sum, channel) => sum + channel.count, 0),
    payments.length,
  );
  assert.equal(
    result.intervals.reduce((sum, interval) => sum + interval.count, 0),
    payments.length,
  );
  assert.equal(
    result.intervals.reduce((sum, interval) => sum + interval.amount, 0),
    result.totalAmount,
  );
  assert.ok(
    Math.abs(
      result.channels.reduce((sum, channel) => sum + channel.share, 0) - 100,
    ) < 0.000001,
  );
  assert.equal(
    result.intervals
      .flatMap((interval) => Object.values(interval.channels))
      .reduce((sum, count) => sum + count, 0),
    payments.length,
  );
  assert.equal(result.intervals.at(-1).count, 3);
  const sameTime = paymentAnalytics(
    payments.map((payment) => ({
      ...payment,
      event_time: payments[0].event_time,
    })),
  );
  assert.equal(sameTime.intervals[0].count, payments.length);
  const empty = paymentAnalytics([]);
  assert.equal(empty.totalAmount, 0);
  assert.ok(
    empty.intervals.every(
      (interval) => interval.from === null && interval.count === 0,
    ),
  );
  assert.ok(empty.channels.every((channel) => channel.share === 0));
  assert.equal(JSON.stringify(payments), original);
});

test("sample screening honors exact counterparty and volume thresholds", () => {
  assert.equal(sampleAlerts(payments).length, 2);
  const batch = payments
    .filter((payment) => payment.source_account_id === "SYN-A100")
    .slice(0, 3);
  assert.equal(
    sampleAlerts(batch.map((payment) => ({ ...payment, amount: 3000 }))).length,
    0,
  );
  assert.equal(
    sampleAlerts(batch.map((payment) => ({ ...payment, amount: 10000 / 3 })))
      .length,
    1,
  );
  assert.equal(
    sampleAlerts(
      batch.slice(0, 2).map((payment) => ({ ...payment, amount: 20000 })),
    ).length,
    0,
  );
  assert.equal(
    sampleAlerts(
      batch.map((payment, index) => ({
        ...payment,
        event_time: `2026-12-30T12:0${index}:30.000Z`,
      })),
    ).length,
    0,
  );
});

test("live is default and sample walkthrough cannot mutate or invoke live services", async (t) => {
  const { api, store, sampleStore, calls } = await fixture(t);
  const sampleHeader = { "X-Axon-Data-Mode": "sample" };
  assert.equal((await api("/state")).data.data_mode, "live");
  const sample = await api("/state", undefined, sampleHeader);
  assert.equal(sample.data.payments.length, 72);
  assert.equal(sample.data.alerts.length, 6);
  assert.deepEqual(
    sample.data.cases.map((item) => item.status),
    ["draft", "approved", "approved"],
  );
  await initializeSample(sampleStore);
  assert.equal(sampleStore.snapshot().cases.length, 3);
  const drafted = await api(
    "/cases/draft",
    { alert_id: sample.data.alerts[0].alert_id },
    sampleHeader,
  );
  assert.equal(drafted.status, 201);
  assert.equal(drafted.data.data_mode, "sample");
  assert.match(drafted.data.narrative, /SAMPLE DEMO CASE/);
  assert.match(drafted.data.model, /not an AI model/);
  assert.equal(
    (
      await api(
        `/cases/${drafted.data.case_id}/approve`,
        { note: "Reviewed the isolated sample case." },
        sampleHeader,
      )
    ).status,
    200,
  );
  assert.equal(
    (
      await api(`/cases/${drafted.data.case_id}/approve`, {
        note: "Must not approve across data modes.",
      })
    ).status,
    404,
  );
  assert.equal(store.snapshot().cases.length, 0);
  assert.equal(sampleStore.snapshot().cases[0].status, "approved");
  assert.deepEqual(calls, []);
  const generated = (await api("/payments/preview", {}, sampleHeader)).data
    .payments;
  assert.equal(
    (await api("/payments/publish", { payments: generated }, sampleHeader)).data
      .accepted,
    24,
  );
  assert.equal(
    (await api("/state", undefined, sampleHeader)).data.payments.length,
    96,
  );
  assert.equal((await api("/state")).data.payments.length, 0);
  assert.deepEqual(calls, []);
  assert.equal(
    (await api("/state", undefined, { "X-Axon-Data-Mode": "invalid" })).status,
    400,
  );
});

test("sample mode can be disabled or explicitly selected at startup without fallback", async (t) => {
  const disabled = await fixture(t, {}, "", { allowSampleMode: false });
  assert.equal((await disabled.api("/state")).data.sample_available, false);
  assert.equal(
    (await disabled.api("/state", undefined, { "X-Axon-Data-Mode": "sample" }))
      .status,
    503,
  );
  const sample = await fixture(t, {}, "", { dataMode: "sample" });
  assert.equal((await sample.api("/state")).data.data_mode, "sample");
  assert.equal(configFromEnv({}).dataMode, "live");
  assert.throws(() => configFromEnv({ DATA_MODE: "other" }), /DATA_MODE/);
  assert.throws(
    () => configFromEnv({ DATA_MODE: "sample", ALLOW_SAMPLE_MODE: "false" }),
    /Sample startup/,
  );
  assert.throws(
    () => configFromEnv({ ALLOW_SAMPLE_MODE: "invalid" }),
    /ALLOW_SAMPLE_MODE/,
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

test("formatted guide section links match headings and ignore fenced examples", () => {
  const sections = guideSections(
    "## 3. Streams Messaging (CSM)\n```text\n## Not a section\n```\n## References",
  );
  assert.deepEqual(sections, [
    {
      title: "3. Streams Messaging (CSM)",
      id: sectionId("3. Streams Messaging (CSM)"),
    },
    { title: "References", id: sectionId("References") },
  ]);
});

test("integration artifact downloads are limited to public configuration templates", async (t) => {
  const { api } = await fixture(t);
  const result = await api("/artifacts/flink-detection.sql");
  assert.equal(result.status, 200);
  assert.equal(result.data.name, "flink-detection.sql");
  assert.match(result.data.content, /\$\{KAFKA_BROKERS\}/);
  assert.equal((await api("/artifacts/.env")).status, 404);
  assert.equal((await api("/artifacts/%2E%2E%2F.env")).status, 404);
});

test("staged preview never queries an installed graph engine for unsent payments", async (t) => {
  const { api, calls } = await fixture(t);
  const result = await api("/graph/preview", {
    payments,
    account_id: "SYN-A100",
  });
  assert.equal(result.data.provider, "dummy");
  assert.deepEqual(calls, []);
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

test("drafts pin the Iceberg snapshot and a failed decision write is reported, not hidden", async (t) => {
  const pinned = [];
  const { api, store } = await fixture(t, {
    snapshot: async () => "2896917894486903015",
    evidence: async (account, snapshot) => {
      pinned.push(snapshot);
      return payments;
    },
    recordDecision: async () => {
      throw new Error("no write access");
    },
  });
  await ingest(store, "alerts", alert);
  const drafted = await api("/cases/draft", { alert_id: alert.alert_id });
  assert.deepEqual(pinned, ["2896917894486903015"]);
  assert.equal(
    drafted.data.evidence.iceberg.snapshot_id,
    "2896917894486903015",
  );
  const approved = await api(`/cases/${drafted.data.case_id}/approve`, {
    note: "Reviewed synthetic evidence.",
  });
  assert.equal(approved.data.status, "approved");
  assert.equal(approved.data.lakehouse_record.state, "failed");
  assert.match(approved.data.lakehouse_record.detail, /not in Iceberg/);
});

test("evidence query reads the pinned snapshot and ignores a malformed one", async () => {
  const statements = [];
  const config = configFromEnv({
    AWC_AUTH_MODE: "jwt",
    AWC_JWT: "test-token",
    TRINO_URL: "https://trino.example",
  });
  const services = createServices(config, {}, {
    request: async (url, options) => {
      statements.push(options.body);
      return {};
    },
  });
  await services.evidence("ACC-1", "123");
  await services.evidence("ACC-1", "1; DROP TABLE x");
  assert.match(statements[0], /payment_events FOR VERSION AS OF 123 WHERE/);
  assert.doesNotMatch(statements[1], /VERSION AS OF|DROP/);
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

test("Kafka OAuth uses the shared renewable AWC token provider without SCRAM credentials", async (t) => {
  const config = configFromEnv({
    AWC_TOKEN_URL: "https://awc.example/token",
    AWC_CLIENT_ID: "test-id",
    AWC_CLIENT_SECRET: "test-secret",
    KAFKA_BROKERS: "broker.example:8443",
    KAFKA_SASL_MECHANISM: "oauthbearer",
  });
  let kafkaOptions;
  let exchanges = 0;
  class TestKafka {
    constructor(options) {
      kafkaOptions = options;
    }
    producer() {
      return { async connect() {}, async disconnect() {} };
    }
    consumer() {
      return {
        events: { CRASH: "crash", DISCONNECT: "disconnect" },
        on() {},
        async connect() {},
        async disconnect() {},
        async subscribe() {},
        async run() {},
      };
    }
  }
  const services = createServices(
    config,
    {},
    {
      KafkaClient: TestKafka,
      request: async () => {
        exchanges++;
        return {
          access_token: "test-bearer",
          token_type: "Bearer",
          expires_in: 3600,
        };
      },
    },
  );
  t.after(() => services.stop());
  await services.start();
  assert.equal(kafkaOptions.sasl.mechanism, "oauthbearer");
  assert.equal(kafkaOptions.sasl.username, undefined);
  assert.deepEqual(await kafkaOptions.sasl.oauthBearerProvider(), {
    value: "test-bearer",
  });
  assert.deepEqual(await kafkaOptions.sasl.oauthBearerProvider(), {
    value: "test-bearer",
  });
  assert.equal(exchanges, 1);
});

test("CSA API connectivity is distinct from detection-job readiness", async () => {
  const env = {
    AWC_AUTH_MODE: "jwt",
    AWC_JWT: "test-token",
    STREAMING_API_URL: "https://csa.example",
  };
  const check = async (overrides = {}, request) => {
    const config = configFromEnv({ ...env, ...overrides });
    const services = createServices(config, {}, { request });
    return (await services.health()).find((service) => service.id === "streaming");
  };
  const apiOnly = await check({}, async (url, options) => {
    assert.equal(options.token, "test-token");
    if (url === "https://csa.example/api/v2/projects")
      return [{ id: "project" }];
    assert.equal(url, "https://csa.example/api/v2/projects/ffffffff/jobs");
    return { jobs: [] };
  });
  assert.equal(apiOnly.state, "connected");
  assert.match(apiOnly.detail, /detection not deployed/);

  const byName = await check({}, async (url) =>
    url.endsWith("/jobs")
      ? { jobs: [{ name: "axon_mule_detection", state: "RUNNING" }] }
      : [],
  );
  assert.equal(byName.state, "verified");
  assert.match(byName.detail, /detection RUNNING, payments not deployed/);

  const running = await check(
    { STREAMING_STATUS_URL: "https://jobs.example/jobs/123" },
    async (url) => url.includes("/api/v2/projects") ? [] : { state: "RUNNING" },
  );
  assert.equal(running.state, "verified");
  assert.match(running.detail, /job is RUNNING/);
  const stopped = await check(
    { STREAMING_STATUS_URL: "https://jobs.example/jobs/123" },
    async (url) => url.includes("/api/v2/projects") ? [] : { state: "FAILED" },
  );
  assert.equal(stopped.state, "blocked");
  assert.match(stopped.detail, /API connected.*not RUNNING/);
  const invalid = await check({}, async () => ({}));
  assert.equal(invalid.state, "blocked");
  assert.match(invalid.detail, /response is invalid/);
});

test("Agent Studio registry connectivity does not claim case-agent readiness", async () => {
  const env = {
    AWC_AUTH_MODE: "jwt",
    AWC_JWT: "test-token",
    AGENT_STUDIO_REGISTRY_URL: "https://registry.example",
  };
  const check = async (overrides = {}, request) => {
    const config = configFromEnv({ ...env, ...overrides });
    const services = createServices(config, {}, { request });
    return (await services.health()).find((service) => service.id === "agent");
  };
  const registry = await check({}, async (url, options) => {
    assert.equal(url, "https://registry.example/api/v1/llm-endpoints");
    assert.equal(options.token, "test-token");
    return { items: [] };
  });
  assert.equal(registry.state, "connected");
  assert.match(registry.detail, /Case-agent drafting is not configured or verified/);

  const adapter = await check(
    { AGENT_DRAFT_URL: "https://adapter.example/draft" },
    async () => ({ items: [] }),
  );
  assert.equal(adapter.state, "configured");
  assert.match(adapter.detail, /adapter configured but not verified/);
  // A draft saved before a restart still counts once the registry answers.
  const restarted = createServices(
    configFromEnv({ ...env, AGENT_DRAFT_URL: "https://adapter.example/draft" }),
    {
      snapshot: () => ({
        cases: [
          { drafted_by: "Agent Studio agent", created_at: "2027-01-01T00:00:00Z" },
        ],
      }),
    },
    { request: async () => ({ items: [] }) },
  );
  const restored = (await restarted.health()).find((s) => s.id === "agent");
  assert.equal(restored.state, "verified");
  assert.match(restored.detail, /Last successful case draft: 2027-01-01/);
  const drafting = createServices(
    configFromEnv({ ...env, AGENT_DRAFT_URL: "https://adapter.example/draft" }),
    {},
    {
      request: async (url) =>
        url.includes("llm-endpoints")
          ? { items: [] }
          : { narrative: "x".repeat(60), model: "m", invocation_id: "i" },
    },
  );
  await drafting.draft({ payments: [] });
  const drafted = (await drafting.health()).find((s) => s.id === "agent");
  assert.equal(drafted.state, "verified");
  const invalid = await check({}, async () => ({}));
  assert.equal(invalid.state, "blocked");
  assert.match(invalid.detail, /registry response is invalid/);
  const denied = await check({}, async () => {
    throw new AppError(502, "Service returned HTTP 401.");
  });
  assert.equal(denied.state, "blocked");
  assert.match(denied.detail, /HTTP 401/);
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
    "flink-alerts-lakehouse.sql",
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
  for (const name of ["flink-lakehouse.sql", "flink-alerts-lakehouse.sql"]) {
    const sql = await readFile(path.join(directory, "generated", name), "utf8");
    assert.match(sql, /'token-exchange-enabled' = 'false'/);
  }
  await run(process.execPath, [script], {
    cwd: directory,
    env: { ...env, FLINK_ICEBERG_AUTH_METHOD: "token-exchange" },
  });
  for (const name of ["flink-lakehouse.sql", "flink-alerts-lakehouse.sql"]) {
    const sql = await readFile(path.join(directory, "generated", name), "utf8");
    assert.match(sql, /'token-exchange-enabled' = 'true'/);
  }
  await assert.rejects(
    run(process.execPath, [script], {
      cwd: directory,
      env: { ...env, FLINK_ICEBERG_AUTH_METHOD: "unsupported" },
    }),
    /FLINK_ICEBERG_AUTH_METHOD must be/,
  );
  const oauthEnv = {
    ...env,
    KAFKA_SASL_MECHANISM: "oauthbearer",
    KAFKA_FLINK_SASL_MECHANISM: "",
    KAFKA_JAAS_CONFIG: "",
    AWC_CLIENT_SECRET: "test\"quoted\\secret'value",
  };
  await run(process.execPath, [script], { cwd: directory, env: oauthEnv });
  for (const name of [
    "flink-detection.sql",
    "flink-lakehouse.sql",
    "flink-alerts-lakehouse.sql",
  ]) {
    const sql = await readFile(path.join(directory, "generated", name), "utf8");
    assert.match(sql, /'properties.sasl.mechanism' = 'OAUTHBEARER'/);
    // The connector relocates Kafka, so every class and property is prefixed.
    const shaded = "org.apache.flink.kafka.shaded.org.apache.kafka";
    for (const text of [
      `${shaded}.common.security.oauthbearer.OAuthBearerLoginModule required`,
      `'${shaded}.common.security.oauthbearer.OAuthBearerLoginCallbackHandler'`,
      `'${shaded}.common.security.oauthbearer.ClientJwtValidator'`,
      `SET 'env.java.opts.all' = '-D${shaded}.sasl.oauthbearer.allowed.urls=https://awc.example/token';`,
    ])
      assert.ok(sql.includes(text), text);
    assert.ok(sql.includes('clientSecret="test\\"quoted\\\\secret\'\'value"'));
    assert.doesNotMatch(sql, /\$\{/);
  }
  await run(process.execPath, [script], {
    cwd: directory,
    env: {
      ...oauthEnv,
      FLINK_CLIENT_ID: "flink-id",
      FLINK_CLIENT_SECRET: "flink-only",
    },
  });
  for (const name of [
    "flink-detection.sql",
    "flink-lakehouse.sql",
    "flink-alerts-lakehouse.sql",
  ]) {
    const sql = await readFile(path.join(directory, "generated", name), "utf8");
    assert.match(sql, /clientId="flink-id"/);
    assert.doesNotMatch(sql, /test-id|quoted/);
  }
  await assert.rejects(
    run(process.execPath, [script], {
      cwd: directory,
      env: { ...oauthEnv, FLINK_CLIENT_ID: "flink-id" },
    }),
    /Set both FLINK_CLIENT_ID/,
  );
  await assert.rejects(
    run(process.execPath, [script], {
      cwd: directory,
      env: { ...oauthEnv, AWC_TOKEN_URL: "https://awc.example/a' -Dx=1" },
    }),
    /JVM option/,
  );
  await assert.rejects(
    run(process.execPath, [script], {
      cwd: directory,
      env: { ...env, TRINO_SCHEMA: "bad;DROP" },
    }),
    /Invalid SQL identifier/,
  );
});

test("Kafka consumer reconnects after an unrecoverable crash", async (t) => {
  const consumers = [];
  class TestKafka {
    producer() {
      return { async connect() {}, async disconnect() {} };
    }
    consumer() {
      const handlers = {};
      const consumer = {
        events: {
          CRASH: "crash",
          DISCONNECT: "disconnect",
          GROUP_JOIN: "join",
        },
        handlers,
        on: (event, handler) => (handlers[event] = handler),
        async connect() {},
        async disconnect() {},
        async subscribe() {},
        async run() {},
      };
      consumers.push(consumer);
      return consumer;
    }
  }
  const services = createServices(
    configFromEnv({ KAFKA_BROKERS: "broker.example:9093" }),
    {},
    { KafkaClient: TestKafka, retryBaseMs: 5 },
  );
  t.after(() => services.stop());
  t.mock.method(console, "error", () => {});
  const streams = async () =>
    (await services.health()).find((service) => service.id === "streams");
  await services.start();
  const error = Object.assign(new Error("secret detail"), {
    name: "KafkaJSSASLAuthenticationError",
  });
  consumers[0].handlers.crash({ payload: { error, restart: true } });
  assert.equal((await streams()).state, "blocked");
  consumers[0].handlers.join();
  assert.equal((await streams()).state, "connected");
  consumers[0].handlers.crash({ payload: { error, restart: false } });
  const down = await streams();
  assert.equal(down.state, "blocked");
  assert.match(down.detail, /KafkaJSSASLAuthenticationError/);
  assert.doesNotMatch(down.detail, /secret detail/);
  await new Promise((resolve) => setTimeout(resolve, 50));
  assert.equal(consumers.length, 2);
  assert.equal((await streams()).state, "connected");
});

test("AI Inference drafts are labeled and are not presented as an Agent Studio agent", async () => {
  const config = configFromEnv({
    AWC_AUTH_MODE: "jwt",
    AWC_JWT: "test-token",
    AI_INFERENCE_URL: "https://caii.example/openai/v1",
    AI_INFERENCE_MODEL: "test-model",
  });
  const services = createServices(
    config,
    {},
    {
      request: async (url, options) => {
        assert.equal(url, "https://caii.example/openai/v1/chat/completions");
        assert.equal(options.token, "test-token");
        const sent = JSON.parse(JSON.parse(options.body).messages[1].content);
        assert.equal(sent.payments.length, 60);
        assert.equal(sent.payments_omitted, 40);
        return {
          id: "chatcmpl-1",
          model: "test-model",
          choices: [{ message: { content: "Case narrative ".repeat(6) } }],
        };
      },
    },
  );
  const draft = await services.draft({ payments: Array(100).fill({}) });
  assert.equal(draft.invocation_id, "chatcmpl-1");
  assert.match(draft.drafted_by, /not an Agent Studio agent/);
});

test("Agent Studio drafts use a fresh session, record the run and free it", async () => {
  const calls = [];
  const runId = "session-1.run";
  const replies = (events) => async (url, options) => {
    calls.push(`${options.method} ${new URL(url).pathname}`);
    const route = new URL(url).pathname;
    if (route.endsWith("/run"))
      return new Response(
        events.map((event) => `data: ${JSON.stringify(event)}\n\n`).join(""),
      );
    if (route.endsWith("/messages"))
      return Response.json({
        messages: [{ type: "assistant", content: "Case brief ".repeat(8) }],
      });
    if (route.endsWith("/usage")) return Response.json({ model: "m" });
    return Response.json({ id: "session-1" });
  };
  const options = { chatUrl: "https://agent.example", token: "t", input: "x" };
  const draft = await runStudioAgent(
    options,
    replies([{ type: "agent:end", runId }]),
  );
  assert.equal(draft.invocation_id, runId);
  assert.equal(draft.model, "m");
  assert.equal(calls[0], "POST /api/sessions");
  assert.equal(calls.at(-1), "DELETE /api/sessions/session-1");

  calls.length = 0;
  await assert.rejects(
    runStudioAgent(
      options,
      replies([{ type: "agent:error", code: "model_required" }]),
    ),
    /model_required/,
  );
  assert.equal(calls.at(-1), "DELETE /api/sessions/session-1");
});
