// Deploy and operate the three Flink SQL jobs in Cloudera Streaming Analytics.
// Usage: node --env-file=.env scripts/flink-jobs.js check|deploy|start|update-auth|status|stop|delete [job ...]
// "check" tests both keys, SQL rendering and API access without submitting.
import { readFile } from "node:fs/promises";
import { configFromEnv } from "../server/config.js";
import { createTokenProvider } from "../server/auth.js";
import { requestJson } from "../server/services.js";
import { flinkJobs } from "../server/flink.js";
import { loadPrivateEnv } from "../server/private-env.js";
import { renderSql } from "./sql-render.js";

const [command, ...only] = process.argv.slice(2);
const commands = ["check", "deploy", "start", "update-auth", "status", "stop", "delete"];
if (!commands.includes(command))
  throw new Error(`Usage: flink-jobs.js ${commands.join("|")} [job ...]`);
if (only.some((key) => !flinkJobs.some((job) => job.key === key)))
  throw new Error(`Jobs: ${flinkJobs.map((job) => job.key).join(", ")}`);
const selected = only.length
  ? flinkJobs.filter((job) => only.includes(job.key))
  : command === "update-auth"
    ? flinkJobs.filter((job) => job.key !== "detection")
    : flinkJobs;
if (!selected.length)
  throw new Error(`Jobs: ${flinkJobs.map((job) => job.key).join(", ")}`);
if (command === "update-auth" && selected.some((job) => job.key === "detection"))
  throw new Error("update-auth applies only to payments and alerts Iceberg jobs.");

const env = await loadPrivateEnv({ ...process.env });
try {
  const key = JSON.parse(
    await readFile(
      env.FLINK_KEY_FILE || "data/private-flink-runtime.json",
      "utf8",
    ),
  );
  env.FLINK_CLIENT_ID ||= key.FLINK_CLIENT_ID;
  env.FLINK_CLIENT_SECRET ||= key.FLINK_CLIENT_SECRET;
} catch (error) {
  if (error.code !== "ENOENT") throw error;
}
const config = configFromEnv(env);
Object.assign(env, {
  KAFKA_BROKERS: config.kafka.brokers.join(","),
  KAFKA_PAYMENTS_TOPIC: config.paymentsTopic,
  KAFKA_ALERTS_TOPIC: config.alertsTopic,
  TRINO_CATALOG: config.trino.catalog,
  TRINO_SCHEMA: config.trino.schema,
  TRINO_PAYMENTS_TABLE: config.trino.table,
});
const origin = config.streaming.apiUrl;
if (!origin) throw new Error("Set STREAMING_API_URL.");
const project = config.streaming.projectId;
// The app key signs in to deploy; only the Flink key goes into job SQL.
const submits = command === "check" || command === "deploy";
if (submits && !(env.FLINK_CLIENT_ID && env.FLINK_CLIENT_SECRET))
  throw new Error(
    "No Flink runtime key. Run 'npm run flink:key -- store' first; the app key is never embedded in job SQL.",
  );
const signIn = (auth) =>
  createTokenProvider(auth, { request: requestJson }).getToken();
const token = await signIn(config.auth);
if (command === "check") {
  await signIn({
    ...config.auth,
    clientId: env.FLINK_CLIENT_ID,
    clientSecret: env.FLINK_CLIENT_SECRET,
  });
  for (const { template } of selected) await renderSql(template, env);
  console.log("Deployment key, Flink key and job SQL: OK");
}
const redact = (text) =>
  [env.FLINK_CLIENT_SECRET, env.AWC_CLIENT_SECRET, token]
    .filter(Boolean)
    .reduce((value, secret) => value.replaceAll(secret, "***"), text);

async function call(path, method = "GET", body) {
  const response = await fetch(origin + path, {
    method,
    redirect: "error",
    signal: AbortSignal.timeout(180000),
    headers: {
      Authorization: `Bearer ${token}`,
      Accept: "application/json",
      ...(body ? { "Content-Type": "application/json" } : {}),
    },
    body: body && JSON.stringify(body),
  });
  const text = await response.text();
  if (!response.ok)
    throw new Error(
      command === "update-auth"
        ? `${method} ${path}: HTTP ${response.status}. Job update failed; inspect CSA logs securely.`
        : redact(`${method} ${path}: HTTP ${response.status} ${text.slice(0, 800)}`),
    );
  return text ? JSON.parse(text) : {};
}

const jobsUrl = `/api/v2/projects/${project}/jobs`;
// SSB's HTTP error truncates a wrapper exception; the job events hold the cause.
const rootCause = async (jobId) => {
  const events = await call(`${jobsUrl}/${jobId}/events`).catch(() => []);
  const text = events.map((event) => event.message).join("\n");
  const causes = text.match(/\b[\w.$]+(?:Exception|Error): [^\\"\n]{1,400}/g);
  return causes ? `\nRoot cause: ${redact(causes.at(-1))}` : "";
};
const existing = async (name) =>
  (await call(jobsUrl)).jobs.find((job) => job.name === name);
const jobConfig = (job) => ({
  job_name: job.name,
  runtime_config: job.runtime_config,
  checkpoint_config: job.checkpoint_config,
  kubernetes_config: job.kubernetes_config,
  autoscaler_config: job.autoscaler_config,
  mv_config: job.mv_config,
});
function catalogAuthSql(sql) {
  const method = env.FLINK_ICEBERG_AUTH_METHOD || "access-key";
  if (!["access-key", "token-exchange"].includes(method))
    throw new Error("FLINK_ICEBERG_AUTH_METHOD must be access-key or token-exchange.");
  const enabled = method === "token-exchange" ? "true" : "false";
  const catalog = /CREATE\s+CATALOG\s+axon\s+WITH\s*\(/gi;
  const declarations = [...sql.matchAll(catalog)];
  if (declarations.length !== 1)
    throw new Error("Expected exactly one axon CREATE CATALOG; no SQL was changed.");
  const start = declarations[0].index + declarations[0][0].length;
  const endMatch = /\)\s*;/.exec(sql.slice(start));
  if (!endMatch) throw new Error("Catalog declaration is incomplete; no SQL was changed.");
  const end = start + endMatch.index;
  const options = sql.slice(start, end);
  if (!/['"]credential['"]\s*=/i.test(options) || !/['"]oauth2-server-uri['"]\s*=/i.test(options))
    throw new Error("Expected Iceberg credential and token URL in the axon catalog; no SQL was changed.");
  const property = /(['"])token-exchange-enabled\1\s*=\s*(['"])(?:true|false)\2/gi;
  const propertyKeys = sql.match(/['"]token-exchange-enabled['"]\s*=/gi) || [];
  const matches = options.match(property) || [];
  if (propertyKeys.length !== matches.length || matches.length > 1)
    throw new Error("Unexpected token-exchange-enabled property; no SQL was changed.");
  const updated = matches.length
    ? options.replace(property, `'token-exchange-enabled' = '${enabled}'`)
    : `\n  'token-exchange-enabled' = '${enabled}',${options}`;
  return sql.slice(0, start) + updated + sql.slice(end);
}
const isStopped = (state) => ["STOPPED", "FAILED"].includes(state);
const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
// CSA can lose track of a job, so ask Flink itself; null means Flink is unreachable.
async function liveFlinkJobs(job) {
  try {
    const { jobs } = await call(`/flink-dashboard/${job.job_id}/jobs/overview`);
    return jobs.filter(
      ({ state }) => !["CANCELED", "FAILED", "FINISHED"].includes(state),
    );
  } catch {
    return null;
  }
}
const isActive = async (job) => {
  const live = await liveFlinkJobs(job);
  return live ? live.length > 0 : !isStopped(job.state);
};
const stop = async (job) => {
  if (!isStopped(job.state))
    await call(`${jobsUrl}/${job.job_id}/stop`, "POST", {
      savepoint: false,
    }).catch(() => {});
  for (let attempt = 0; attempt < 12; attempt++) {
    const live = await liveFlinkJobs(job);
    if (live?.length === 0) return;
    if (!live && isStopped((await call(`${jobsUrl}/${job.job_id}`)).state))
      return;
    // CSA's stop had time to work and Flink still runs the job: cancel it there.
    if (attempt === 2)
      for (const { jid } of live ?? [])
        await call(
          `/flink-dashboard/${job.job_id}/jobs/${jid}?mode=cancel`,
          "PATCH",
        );
    await pause(5000);
  }
  throw new Error(
    `Job ${job.job_id} is not confirmed stopped; check Flink before starting it again.`,
  );
};

async function describe(job) {
  if (!job) return "not created";
  let detail = `${job.state} (job ${job.job_id})`;
  if (job.state === "RUNNING" && job.flink_job_id) {
    const flink = `/flink-dashboard/${job.job_id}/jobs/${job.flink_job_id}`;
    try {
      const { counts } = await call(`${flink}/checkpoints`);
      detail += `, checkpoints completed ${counts.completed}, failed ${counts.failed}`;
    } catch {
      detail += ", Flink did not answer";
    }
  }
  // The CSA UI reads this separate status, which can disagree with the job list.
  const shown = await call(`${jobsUrl}/${job.job_id}/state`).catch(() => null);
  if (shown?.state && shown.state !== job.state)
    detail += `; the CSA UI shows ${shown.state}`;
  return detail;
}

for (const { key, name, template } of selected) {
  let job = await existing(name);
  if (command === "status" || command === "check") {
    console.log(`${key}: ${await describe(job)}`);
    continue;
  }
  if (command === "stop" || command === "delete") {
    if (!job) {
      console.log(`${key}: not created`);
      continue;
    }
    await stop(job);
    if (command === "delete")
      await call(`${jobsUrl}/${job.job_id}`, "DELETE");
    console.log(`${key}: ${command === "stop" ? "stopped" : "deleted"}`);
    continue;
  }
  if (command === "start" || command === "update-auth") {
    if (!job) throw new Error(`${key}: job not found; no job was created.`);
    if (await isActive(job)) {
      if (command === "start") {
        console.log(`${key}: already running (job ${job.job_id}); left unchanged.`);
        continue;
      }
      throw new Error(
        `${key}: job is RUNNING; nothing was changed. Run 'npm run flink:jobs -- stop ${key}', then 'npm run flink:jobs -- update-auth ${key}'.`,
      );
    }
    job = await call(`${jobsUrl}/${job.job_id}`);
    if (typeof job.sql !== "string")
      throw new Error(`${key}: saved SQL is unavailable; no changes made.`);
    const sql = command === "start" ? job.sql : catalogAuthSql(job.sql);
    const body = { sql, job_config: jobConfig(job), mv_endpoints: job.mv_endpoints };
    if (command === "update-auth") {
      await call(`${jobsUrl}/${job.job_id}`, "PUT", body);
      const saved = await call(`${jobsUrl}/${job.job_id}`);
      if (saved.sql !== sql)
        throw new Error(`${key}: saved SQL did not match; the job was not started.`);
    }
    const result = await call(`/internal/job/${job.job_id}/execute`, "POST", body);
    if ((result.responses ?? []).some((response) => response.type === "error"))
      throw new Error(`${key}: execution failed; inspect CSA logs securely.`);
    await new Promise((resolve) => setTimeout(resolve, 20000));
    const current = await existing(name);
    const detail = await describe(current);
    if (current?.state !== "RUNNING")
      throw new Error(`${key}: ${detail} after execution; check CSA before retrying.`);
    console.log(`${key}: ${detail}; existing job ID retained.`);
    continue;
  }
  if (job?.state === "RUNNING") {
    console.log(`${key}: already RUNNING (job ${job.job_id}); left unchanged.`);
    continue;
  }
  if (job)
    throw new Error(`${key}: existing job ${job.job_id} is ${job.state}; deploy will not delete it. Use start or update-auth, or update it in CSA.`);
  const sql = (await renderSql(template, env)).replace(/^--.*\n/gm, "");
  const body = {
    sql,
    job_config: {
      job_name: name,
      // Each job gets its own cluster, so its JVM options apply.
      runtime_config: {
        execution_mode: "APPLICATION",
        runtime_mode: "STREAMING",
        parallelism: 1,
      },
    },
  };
  job = await call(jobsUrl, "POST", body);
  // The internal route runs the multi-statement script in one SSB session; it
  // only accepts jobs in the user's active project (ssb_default by default).
  let failure;
  try {
    const result = await call(
      `/internal/job/${job.job_id}/execute`,
      "POST",
      body,
    );
    const error = (result.responses ?? []).find((r) => r.type === "error");
    if (error) failure = redact(JSON.stringify(error).slice(0, 800));
  } catch (error) {
    failure = error.message;
  }
  if (failure)
    throw new Error(`${key}: ${failure}${await rootCause(job.job_id)}`);
  await new Promise((resolve) => setTimeout(resolve, 20000));
  console.log(`${key}: ${await describe(await existing(name))}`);
}
if (command === "check") console.log("Nothing was submitted.");
if (command === "deploy")
  console.log("Deployed SQL contains the Flink key; delete the jobs and revoke the key after the demo.");
