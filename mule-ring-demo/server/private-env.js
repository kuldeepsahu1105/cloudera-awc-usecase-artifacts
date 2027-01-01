import { readFile, stat } from "node:fs/promises";

const allowed = [
  "AWC_AUTH_MODE",
  "AWC_CLIENT_ID",
  "AWC_CLIENT_SECRET",
  "KAFKA_BROKERS",
  "KAFKA_USERNAME",
  "KAFKA_PASSWORD",
  "KAFKA_CA_FILE",
  "STREAMING_STATUS_URL",
  "STREAMING_TOKEN",
  "AGENT_DRAFT_URL",
  "AGENT_CHAT_URL",
  "AGENT_TOKEN",
];

// Fills settings that are unset in the environment from the owner-only private
// file, so commands work from an ordinary terminal.
export async function loadPrivateEnv(env = process.env) {
  const file = env.AWC_KEY_FILE || "data/private-awc-runtime.json";
  let values;
  try {
    if (process.platform !== "win32" && (await stat(file)).mode & 0o077)
      throw new Error(`${file} must be owner-only: chmod 600 ${file}`);
    values = JSON.parse(await readFile(file, "utf8"));
  } catch (error) {
    if (error.code === "ENOENT") return env;
    // A JSON parse message can quote the file, which holds secrets.
    if (error instanceof SyntaxError)
      throw new Error(`${file} is not valid JSON.`);
    throw error;
  }
  // Never pair an ID from one source with a secret from another.
  const hasKey = env.AWC_CLIENT_ID || env.AWC_CLIENT_SECRET;
  for (const name of allowed) {
    if (hasKey && name.startsWith("AWC_CLIENT_")) continue;
    if (!env[name] && typeof values[name] === "string") env[name] = values[name];
  }
  return env;
}
