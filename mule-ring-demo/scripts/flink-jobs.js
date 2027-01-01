// Deploy and operate the three Flink SQL jobs in Cloudera Streaming Analytics.
// Usage: node --env-file=.env scripts/flink-jobs.js check|deploy|status|stop|delete [job ...]
// "check" tests both keys, SQL rendering and API access without submitting.
import { readFile } from "node:fs/promises";
import { configFromEnv } from "../server/config.js";
import { createTokenProvider } from "../server/auth.js";
import { requestJson } from "../server/services.js";
import { flinkJobs } from "../server/flink.js";
import { loadPrivateEnv } from "../server/private-env.js";
import { renderSql } from "./sql-render.js";

const [command, ...only] = process.argv.slice(2);
if (!["check", "deploy", "status", "stop", "delete"].includes(command))
  throw new Error(
    "Usage: flink-jobs.js check|deploy|status|stop|delete [job ...]",
  );
const selected = only.length
  ? flinkJobs.filter((job) => only.includes(job.key))
  : flinkJobs;
if (!selected.length)
  throw new Error(`Jobs: ${flinkJobs.map((job) => job.key).join(", ")}`);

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
      redact(
        `${method} ${path}: HTTP ${response.status} ${text.slice(0, 800)}`,
      ),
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
const stop = async (job) => {
  if (job.state !== "STOPPED" && job.state !== "FAILED")
    await call(`${jobsUrl}/${job.job_id}/stop`, "POST", { savepoint: false });
};

async function describe(job) {
  if (!job) return "not created";
  let detail = `${job.state} (job ${job.job_id})`;
  if (job.state === "RUNNING" && job.flink_job_id) {
    const flink = `/flink-dashboard/${job.job_id}/jobs/${job.flink_job_id}`;
    const { counts } = await call(`${flink}/checkpoints`);
    detail += `, checkpoints completed ${counts.completed}, failed ${counts.failed}`;
  }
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
  if (job?.state === "RUNNING") {
    console.log(`${key}: already RUNNING (job ${job.job_id}); stop it to redeploy.`);
    continue;
  }
  // Recreate so the stored SQL always matches the current template and key.
  if (job) {
    await stop(job);
    await call(`${jobsUrl}/${job.job_id}`, "DELETE");
  }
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
