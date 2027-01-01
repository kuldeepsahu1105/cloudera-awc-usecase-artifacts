// Publishes, deploys, inspects and removes the Agent Studio case-drafting agent
// from integrations/agent-studio/case-drafter. Run with:
//   npm run agent -- publish|deploy|status|events|delete
import { createHash, randomUUID } from "node:crypto";
import { execFile } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { createTokenProvider } from "../server/auth.js";
import { configFromEnv } from "../server/config.js";
import { loadPrivateEnv } from "../server/private-env.js";

const AGENT = "axon-mule-case-drafter";
const source = fileURLToPath(
  new URL("../integrations/agent-studio/case-drafter", import.meta.url),
);

await loadPrivateEnv();
const config = configFromEnv();
const registry = (process.env.AGENT_STUDIO_ARTIFACTS_URL || "").replace(/\/$/, "");
const factory = (process.env.AGENT_STUDIO_FACTORY_URL || "").replace(/\/$/, "");
const auth = createTokenProvider(config.auth, {
  request: async (url, options) => (await call(url, options, false)).body,
});

async function call(url, options = {}, authenticated = true) {
  const headers = { ...options.headers };
  if (authenticated) headers.Authorization = `Bearer ${await auth.getToken()}`;
  const response = await fetch(url, {
    ...options,
    headers,
    redirect: "error",
    signal: AbortSignal.timeout(60000),
  });
  const text = await response.text();
  let body = text;
  try {
    body = JSON.parse(text);
  } catch {}
  if (!response.ok)
    throw new Error(
      `${options.method || "GET"} ${url} returned ${response.status}: ${text.slice(0, 600)}`,
    );
  return { status: response.status, body };
}

function need(value, name) {
  if (!value) throw new Error(`Set ${name} in .env.`);
  return value;
}

async function publish() {
  const dir = await mkdtemp(path.join(tmpdir(), "case-drafter-"));
  try {
    const archive = path.join(dir, "case-drafter.tar.gz");
    await promisify(execFile)(
      "tar",
      ["-czf", archive, "-C", source, "AGENTS.md", "config.json"],
      { env: { ...process.env, COPYFILE_DISABLE: "1" } },
    );
    const bytes = await readFile(archive);
    const form = new FormData();
    form.set("artifact_name", AGENT);
    form.set("scope", process.env.AGENT_SCOPE || "user");
    form.set("version_conflict_strategy", "auto-bump");
    form.set("archive", new Blob([bytes]), "case-drafter.tar.gz");
    const { body } = await call(
      `${need(registry, "AGENT_STUDIO_ARTIFACTS_URL")}/api/v1/artifacts/agents/create`,
      { method: "POST", body: form },
    );
    console.log(JSON.stringify(body, null, 2));
    console.log(`archive sha256: ${createHash("sha256").update(bytes).digest("hex")}`);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

const deployments = async () =>
  (await call(`${need(factory, "AGENT_STUDIO_FACTORY_URL")}/api/v1/agent-deployment`))
    .body.items.filter((item) => JSON.stringify(item).includes(AGENT));

async function deploy(artifactId) {
  need(artifactId, "the artifact ID as the second argument (printed by publish)");
  const { body } = await call(
    `${need(factory, "AGENT_STUDIO_FACTORY_URL")}/api/v1/agent-deployment`,
    {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "Idempotency-Key": `deploy-${randomUUID()}`,
      },
      body: JSON.stringify({
        workloadType: "DurableAgent",
        displayName: AGENT,
        template: { artifactId },
        resources: { cpu: "500m", memory: "1Gi" },
        harnessConfig: { model: process.env.AGENT_MODEL_GRANT || "default" },
        deploymentMode: "Session",
        session: {
          idleTTL: "15m",
          maxSessionAge: "4h",
          unhealthyGrace: "60s",
          creationTimeout: "60s",
          firstTurnTimeout: "5m",
          maxDrainDuration: "0s",
          maxConcurrent: 2,
        },
        ui: {
          enabled: true,
          resources: { cpu: "500m", memory: "1Gi" },
          hostPrefix: "ui-",
        },
      }),
    },
  );
  console.log(JSON.stringify(body, null, 2));
}

const [command = "status", argument] = process.argv.slice(2);
try {
  if (command === "publish") await publish();
  else if (command === "deploy") await deploy(argument);
  else if (command === "status")
    console.log(JSON.stringify(await deployments(), null, 2));
  else if (command === "events")
    console.log(
      JSON.stringify(
        (
          await call(
            `${need(factory, "AGENT_STUDIO_FACTORY_URL")}/api/v1/agent-deployment/${encodeURIComponent(need(argument, "the deployment ID"))}/events`,
          )
        ).body,
        null,
        2,
      ),
    );
  else if (command === "delete") {
    await call(
      `${need(factory, "AGENT_STUDIO_FACTORY_URL")}/api/v1/agent-deployment/${encodeURIComponent(need(argument, "the deployment ID"))}`,
      { method: "DELETE" },
    );
    console.log(`Deleted deployment ${argument}.`);
  } else throw new Error("Use publish, deploy, status, events or delete.");
} catch (error) {
  console.error(`FAIL  ${error.message}`);
  process.exit(1);
}
