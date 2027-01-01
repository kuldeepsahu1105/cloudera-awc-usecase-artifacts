// Find Kafka records that exist in the public Route 53 zone but not in the
// private zone of the same name, and optionally create them.
// Usage: node --env-file=.env scripts/private-dns.js [check|apply] [--yes]
// Needs the AWS CLI; AWS_PROFILE selects the account that owns the zones.
import { execFile } from "node:child_process";
import { createInterface } from "node:readline/promises";
import { promisify } from "node:util";
import { loadPrivateEnv } from "../server/private-env.js";

const command = process.argv[2] || "check";
const confirmed = process.argv.includes("--yes");
if (!["check", "apply"].includes(command))
  throw new Error("Usage: private-dns.js [check|apply] [--yes]");

await loadPrivateEnv();
const bootstrap = (process.env.KAFKA_BROKERS || "")
  .split(",")[0]
  .trim()
  .replace(/:\d+$/, "")
  .replace(/\.$/, "")
  .toLowerCase();
if (!bootstrap) throw new Error("Set KAFKA_BROKERS.");

const aws = async (...args) => {
  const { stdout } = await promisify(execFile)(
    "aws",
    ["route53", ...args, "--output", "json"],
    { maxBuffer: 32 * 1024 * 1024 },
  );
  return JSON.parse(stdout);
};

// The closest parent domain that has both a public and a private zone.
async function zonePair() {
  const { HostedZones } = await aws("list-hosted-zones");
  const labels = bootstrap.split(".");
  for (let i = 1; i < labels.length - 1; i++) {
    const name = `${labels.slice(i).join(".")}.`;
    const named = HostedZones.filter((zone) => zone.Name === name);
    const pick = (isPrivate, override) => {
      const matches = named.filter(
        (zone) =>
          zone.Config.PrivateZone === isPrivate &&
          (!override || zone.Id.endsWith(`/${override}`)),
      );
      if (matches.length > 1)
        throw new Error(
          `Several ${isPrivate ? "private" : "public"} zones are named ${name} Set ${isPrivate ? "PRIVATE" : "PUBLIC"}_ZONE_ID.`,
        );
      return matches[0];
    };
    const publicZone = pick(false, process.env.PUBLIC_ZONE_ID);
    const privateZone = pick(true, process.env.PRIVATE_ZONE_ID);
    if (publicZone && privateZone) return { name, publicZone, privateZone };
  }
  throw new Error(`No public and private zone pair covers ${bootstrap}.`);
}

const records = async (zone) =>
  (await aws("list-resource-record-sets", "--hosted-zone-id", zone.Id))
    .ResourceRecordSets;

const { name, publicZone, privateZone } = await zonePair();
const [first, ...rest] = bootstrap.split(".");
const parent = `${rest.join(".")}.`;
const kafkaName = (recordName) => {
  if (!recordName.endsWith(`.${parent}`)) return false;
  const label = recordName.slice(0, -parent.length - 1);
  return (
    label === first ||
    (label.startsWith(`${first}-`) &&
      /^\d+-broker$/.test(label.slice(first.length + 1)))
  );
};

// IPv4 only: the cluster VPC resolves A records, matching the console records.
const wanted = (await records(publicZone)).filter(
  (record) =>
    ["A", "CNAME"].includes(record.Type) && kafkaName(record.Name.toLowerCase()),
);
if (!wanted.length)
  throw new Error(`The public zone has no records for ${bootstrap}.`);
const present = new Set(
  (await records(privateZone))
    .filter((record) => ["A", "CNAME"].includes(record.Type))
    .map((record) => record.Name.toLowerCase()),
);
const missing = wanted.filter(
  (record) => !present.has(record.Name.toLowerCase()),
);

console.log(`Zone pair: ${name}`);
for (const record of wanted)
  console.log(
    `${present.has(record.Name.toLowerCase()) ? "present" : "MISSING"}  ${record.Type}  ${record.Name} -> ${record.AliasTarget?.DNSName ?? record.ResourceRecords.map((r) => r.Value).join(",")}`,
  );

if (!missing.length) {
  console.log("The private zone has every Kafka record. Nothing to change.");
} else if (command === "check") {
  console.log(
    `${missing.length} record(s) missing. Review, then run "apply" (add --yes to skip the prompt).`,
  );
  process.exitCode = 2;
} else {
  if (!confirmed) {
    if (!process.stdin.isTTY)
      throw new Error("No terminal to confirm on. Add --yes to apply.");
    const terminal = createInterface({
      input: process.stdin,
      output: process.stdout,
    });
    const answer = await terminal.question(
      `Create ${missing.length} record(s) in the private zone? Type yes: `,
    );
    terminal.close();
    if (answer.trim() !== "yes") throw new Error("Cancelled. Nothing changed.");
  }
  // CREATE, never UPSERT, so an existing record is never overwritten.
  const result = await aws(
    "change-resource-record-sets",
    "--hosted-zone-id",
    privateZone.Id,
    "--change-batch",
    JSON.stringify({
      Comment: "Private copies of public Kafka records for in-cluster clients",
      Changes: missing.map((record) => ({
        Action: "CREATE",
        ResourceRecordSet: record,
      })),
    }),
  );
  console.log(
    `Submitted ${result.ChangeInfo.Id} (${result.ChangeInfo.Status}). Clients may cache the old "not found" for up to 15 minutes.`,
  );
}
