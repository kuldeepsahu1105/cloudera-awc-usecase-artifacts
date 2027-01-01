// Integration test for case drafting: sends synthetic fixture evidence through the
// app's drafting code to the configured AI Inference endpoint or agent adapter.
// Nothing is published or saved.
import { configFromEnv } from "../server/config.js";
import { syntheticBatch } from "../server/domain.js";
import { createSampleServices, sampleAlerts } from "../server/sample.js";
import { createServices } from "../server/services.js";
import { loadPrivateEnv } from "../server/private-env.js";

await loadPrivateEnv();
const config = configFromEnv();
if (!config.agent.url && !config.agent.chatUrl && !config.inference.url) {
  console.error(
    "Set AGENT_CHAT_URL, AGENT_DRAFT_URL, or AI_INFERENCE_URL and AI_INFERENCE_MODEL, in .env.",
  );
  process.exit(1);
}

const middleOfMinute = new Date(Math.floor(Date.now() / 60000) * 60000 + 30000);
const payments = syntheticBatch(middleOfMinute, "TEST");
const alert = sampleAlerts(payments).find((a) => a.rule === "FAN_OUT");
const sample = createSampleServices({ snapshot: () => ({ payments }) });
const evidence = {
  alert,
  payments: await sample.evidence(alert.account_id),
  governance: await sample.metadata(),
  graph: await sample.graph(payments, alert.account_id),
  limitations: [
    "Integration test with synthetic fixture evidence, not Kafka, Flink or Trino results.",
  ],
};

const started = Date.now();
try {
  const draft = await createServices(config, null).draft(evidence);
  console.log(
    [
      `PASS  ${draft.drafted_by}`,
      `model:         ${draft.model}`,
      `invocation_id: ${draft.invocation_id}`,
      `duration:      ${((Date.now() - started) / 1000).toFixed(1)}s`,
      `evidence:      ${evidence.payments.length} synthetic payments, ${evidence.graph.cycles.length} graph cycles (${evidence.graph.provider})`,
      "",
      draft.narrative,
    ].join("\n"),
  );
} catch (error) {
  console.error(`FAIL  ${error.message}`);
  process.exit(1);
}
