// Manage the dedicated, revocable AWC access key the Flink jobs use.
// Usage: node --env-file=.env scripts/flink-key.js create|store|list|revoke
// "store" saves a key made in the AWC console, for sessions Knox does not let
// create keys through the API.
import { chmod, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { createInterface } from "node:readline/promises";
import { Writable } from "node:stream";
import { configFromEnv } from "../server/config.js";
import { createTokenProvider } from "../server/auth.js";
import { requestJson } from "../server/services.js";
import { loadPrivateEnv } from "../server/private-env.js";

const file = process.env.FLINK_KEY_FILE || "data/private-flink-runtime.json";
const keyName = process.env.FLINK_KEY_NAME || "axon-mule-flink-demo";
const command = process.argv[2];
if (!["create", "store", "list", "revoke"].includes(command))
  throw new Error("Usage: flink-key.js create|store|list|revoke");

const save = async (values) => {
  await mkdir("data", { recursive: true, mode: 0o700 });
  await writeFile(file, JSON.stringify(values), { mode: 0o600, flag: "wx" });
  await chmod(file, 0o600);
};

const stored = async () => {
  try {
    return JSON.parse(await readFile(file, "utf8"));
  } catch (error) {
    if (error.code === "ENOENT") return undefined;
    throw error;
  }
};

async function store() {
  if (await stored())
    throw new Error(`${file} already exists. Revoke or remove it first.`);
  let muted = false;
  const output = new Writable({
    write(chunk, _, done) {
      if (!muted) process.stdout.write(chunk);
      done();
    },
  });
  const terminal = createInterface({
    input: process.stdin,
    output,
    terminal: true,
  });
  const hidden = async (label) => {
    const answer = terminal.question(label);
    muted = true;
    const value = (await answer).trim();
    muted = false;
    process.stdout.write("\n");
    if (!value) throw new Error("A value is required.");
    return value;
  };
  const id = await hidden("Flink access key client ID (hidden): ");
  const secret = await hidden("Flink access key client secret (hidden): ");
  terminal.close();
  await save({
    FLINK_CLIENT_ID: id,
    FLINK_CLIENT_SECRET: secret,
    name: keyName,
  });
  console.log(`Stored in ${file} (0600).`);
}

if (command === "store") {
  await store();
  process.exit(0);
}
await loadPrivateEnv();
const config = configFromEnv();
const token = await createTokenProvider(config.auth, {
  request: requestJson,
}).getToken();
const url = `${new URL(config.auth.url).origin}/api/v1/auth/access-keys/credentials`;
const send = (path, method = "GET", body) =>
  fetch(url + path, {
    method,
    redirect: "error",
    signal: AbortSignal.timeout(30000),
    headers: {
      Authorization: `Bearer ${token}`,
      Accept: "application/json",
      ...(body ? { "Content-Type": "application/json" } : {}),
    },
    body: body && JSON.stringify(body),
  });
if (command === "create") {
  if (await stored())
    throw new Error(`${file} already exists. Revoke it before creating another.`);
  const response = await send("", "POST", {
    name: keyName,
    description: "Axon mule-ring demo Flink jobs. Revoke after the demo.",
  });
  if (response.status !== 201)
    throw new Error(
      `Key creation failed with HTTP ${response.status}. Knox refuses key creation from access-key sessions: create '${keyName}' in the AWC console, then run "flink-key.js store".`,
    );
  const key = await response.json();
  await save({
    FLINK_CLIENT_ID: key.client_id,
    FLINK_CLIENT_SECRET: key.client_secret,
    name: keyName,
    principal: key.principal,
    issued_at: key.issued_at,
  });
  console.log(
    `Created key '${keyName}' for principal '${key.principal}'. Secret stored only in ${file} (0600).`,
  );
} else if (command === "list") {
  const response = await send("");
  if (!response.ok) throw new Error(`Listing failed: HTTP ${response.status}.`);
  const body = await response.json();
  const own = (await stored())?.FLINK_CLIENT_ID;
  for (const key of body.items ?? body.credentials ?? body)
    console.log(
      `${key.client_id === own ? "*" : " "} ${key.name}  issued ${key.issued_at}`,
    );
  console.log("* = the key stored for Flink. Keys never expire; revoke manually.");
} else {
  const key = await stored();
  if (!key) throw new Error(`No key stored in ${file}.`);
  const response = await send("/revoke", "DELETE", {
    client_id: key.FLINK_CLIENT_ID,
  });
  if (!response.ok) throw new Error(`Revocation failed: HTTP ${response.status}.`);
  await rm(file);
  console.log(`Revoked '${key.name}' and removed ${file}.`);
}
